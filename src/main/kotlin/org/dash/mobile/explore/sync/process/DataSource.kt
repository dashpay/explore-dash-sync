package org.dash.mobile.explore.sync.process

import com.google.gson.Gson
import com.google.gson.JsonElement
import com.google.gson.JsonObject
import com.google.gson.reflect.TypeToken
import com.google.gson.stream.JsonReader
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.transform
import kotlinx.coroutines.withContext
import okhttp3.logging.HttpLoggingInterceptor
import org.dash.mobile.explore.sync.notice
import org.dash.mobile.explore.sync.process.data.Data
import org.dash.mobile.explore.sync.slack.SlackMessenger
import org.slf4j.Logger
import kotlinx.coroutines.delay
import retrofit2.HttpException
import java.io.FileNotFoundException
import java.io.IOException
import java.io.InputStreamReader
import java.sql.PreparedStatement
import java.util.Properties

// Transient-failure retry policy shared by the API data sources.
private const val MAX_ATTEMPTS = 3
private const val INITIAL_RETRY_DELAY_MS = 5_000L

private const val HTTP_TOO_MANY_REQUESTS = 429
private const val HTTP_SERVER_ERROR = 500

abstract class DataSource<T>(val slackMessenger: SlackMessenger, val debugMode: Boolean) where T : Data {

    private val usStatesAbbrMap: Map<String?, String?>
    protected val loggingLevel = if (debugMode)
        HttpLoggingInterceptor.Level.BODY
    else HttpLoggingInterceptor.Level.HEADERS

    init {
        val gsonReader = Gson()
        val type = object : TypeToken<Map<String?, String?>?>() {}.type
        val statesJson = JsonReader(InputStreamReader(javaClass.classLoader.getResourceAsStream("states_hash.json")!!))
        usStatesAbbrMap = gsonReader.fromJson(statesJson, type) as Map<String?, String?>
    }

    abstract val logger: Logger

    open fun generateHtmlFile(): String? = null

    protected abstract fun getRawData(): Flow<T>

    fun getData(statement: PreparedStatement) = getRawData()
        .transform { data ->
            data.transferInto(statement)
            emit(data)
        }

    suspend fun getDataList(): List<T> {
        val result = arrayListOf<T>()
        getRawData().collect { item ->
            result.add(item)
        }
        return result
    }

    inline fun <reified T> convertJsonData(inKey: String, inData: JsonObject): T? {
        return try {
            val data = inData.get(inKey)
            if (data == null || data.isJsonNull) {
                return null
            }
            val primitiveData = inData.get(inKey).asJsonPrimitive
            when {
                T::class == String::class && primitiveData.isString -> primitiveData.asString as T
                T::class == Int::class && primitiveData.isNumber -> primitiveData.asInt as T
                T::class == Long::class && primitiveData.isNumber -> primitiveData.asLong as T
                T::class == Double::class && primitiveData.isNumber -> primitiveData.asDouble as T
                T::class == Boolean::class && primitiveData.isBoolean -> primitiveData.asBoolean as T
                else -> {
                    throw IllegalArgumentException("$inKey is not a ${T::class} ($primitiveData)")
                }
            }
        } catch (ex: IllegalStateException) {
            logger.error("$inKey is not a JSON primitive (${inData.get(inKey)})")
            throw ex
        }
    }

    /**
     * Runs [block], retrying transient failures with exponential backoff.
     *
     * Retried: [IOException] (socket timeouts, connection resets) and HTTP 429 or 5xx,
     * which is what an overloaded or still-starting API returns. Not retried: 4xx, which
     * means the request itself is wrong and would fail again identically.
     *
     * If every attempt fails the final exception propagates, so the sync fails loudly
     * rather than publishing a partial database.
     */
    protected suspend fun <R> withRetry(
        description: String,
        attempts: Int = MAX_ATTEMPTS,
        initialDelayMillis: Long = INITIAL_RETRY_DELAY_MS,
        block: suspend () -> R
    ): R {
        var delayMillis = initialDelayMillis
        repeat(attempts - 1) { attempt ->
            try {
                return block()
            } catch (ex: Exception) {
                // Also rethrows CancellationException, which must never be swallowed.
                if (!isRetryable(ex)) {
                    throw ex
                }
                logger.warn(
                    "$description failed (attempt ${attempt + 1} of $attempts): ${ex.message}" +
                        " - retrying in ${delayMillis}ms"
                )
                delay(delayMillis)
                delayMillis *= 2
            }
        }
        return block()
    }

    /** Network faults, rate limiting and server errors are worth another attempt; 4xx is not. */
    private fun isRetryable(ex: Exception) = when (ex) {
        is IOException -> true
        is HttpException -> ex.code() == HTTP_TOO_MANY_REQUESTS || ex.code() >= HTTP_SERVER_ERROR
        else -> false
    }

    suspend fun getProperties(): Properties {
        logger.notice("Getting secrets")
        val properties = Properties()
        val inputStream = javaClass.classLoader.getResourceAsStream("service.properties")
            ?: throw FileNotFoundException("service properties not found")
        inputStream.use { withContext(Dispatchers.IO) { properties.load(inputStream) } }

        return properties
    }

    /** replace state abbr and modified name with the classified one
     * e.g.
     * "AL" -> "Alabama"
     * " Hawaii" -> "Hawaii"
     * "New,Hampshire " -> "New Hampshire"
     * etc.
     */
    fun fixStateName(inState: JsonElement) = if (inState.isJsonNull || inState.asString.isEmpty()) {
        null
    } else {
        // replace state abbr with the full name e.g. AL -> Alabama, etc.
        val inStateStr = inState.asString.replace(',', ' ').trim()
        usStatesAbbrMap[inStateStr] ?: inStateStr
    }

    fun fixStateName(stateAbbreviation: String): String {
        val trimmed = stateAbbreviation.replace(',', ' ').trim()
        return usStatesAbbrMap[trimmed] ?: stateAbbreviation
    }
}
