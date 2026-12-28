package com.openengage.sdk

import android.content.Context
import androidx.work.BackoffPolicy
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import java.util.concurrent.TimeUnit

/**
 * WorkManager flush worker (05 §3.2): unique work `openengage-flush-v1`
 * (KEEP policy), CONNECTED network constraint, exponential backoff criteria
 * (≥10 s platform minimum). The Room queue is the durable source of truth;
 * unacked envelopes are simply re-sent with the same messageIds.
 */
class FlushWorker(
    appContext: Context,
    params: WorkerParameters,
) : CoroutineWorker(appContext, params) {

    override suspend fun doWork(): Result {
        val client = OpenEngage.clientOrNull() ?: return Result.failure()
        val before = try {
            client.queuedCount()
        } catch (t: Throwable) {
            return Result.retry()
        }
        if (before == 0) return Result.success()
        client.flush()
        val after = try {
            client.queuedCount()
        } catch (t: Throwable) {
            return Result.retry()
        }
        return if (after < before || after == 0) Result.success() else Result.retry()
    }
}

object FlushScheduler {
    const val UNIQUE_WORK_NAME = "openengage-flush-v1"

    fun enqueue(context: Context) {
        val request = OneTimeWorkRequestBuilder<FlushWorker>()
            .setConstraints(
                Constraints.Builder()
                    .setRequiredNetworkType(NetworkType.CONNECTED)
                    .build(),
            )
            .setBackoffCriteria(BackoffPolicy.EXPONENTIAL, 10, TimeUnit.SECONDS)
            .build()
        try {
            WorkManager.getInstance(context.applicationContext)
                .enqueueUniqueWork(UNIQUE_WORK_NAME, ExistingWorkPolicy.KEEP, request)
        } catch (t: Throwable) {
            // WorkManager unavailable (e.g. uninitialized in tests): in-process
            // timer/connectivity flush in the client still drains the queue.
        }
    }
}
