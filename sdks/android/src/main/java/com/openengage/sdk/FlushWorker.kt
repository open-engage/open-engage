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

/** Pure worker outcome decision (A05): partial progress schedules a follow-up job. */
enum class FlushWorkerOutcome { SUCCESS, FOLLOW_UP, RETRY }

object FlushWorkerDecision {
    fun decide(before: Int, after: Int): FlushWorkerOutcome = when {
        after == 0 -> FlushWorkerOutcome.SUCCESS
        after < before -> FlushWorkerOutcome.FOLLOW_UP
        else -> FlushWorkerOutcome.RETRY
    }
}

/**
 * WorkManager flush worker (05 §3.2/A05): unique work `openengage-flush-v1`,
 * CONNECTED network constraint, exponential backoff (>=10 s platform minimum).
 * A fresh process rebuilds the client from the host-provided safe config; a
 * missing config returns retry instead of a permanent failure. Background
 * diagnostics carry code/count only, never raw envelopes.
 */
class FlushWorker(
    appContext: Context,
    params: WorkerParameters,
) : CoroutineWorker(appContext, params) {

    override suspend fun doWork(): Result {
        val client = OpenEngage.clientOrNull() ?: OpenEngage.ensureInitialized(applicationContext)
            ?: return Result.retry()
        val before = try {
            client.queuedCount()
        } catch (t: Throwable) {
            return Result.retry()
        }
        if (before == 0) return Result.success()
        client.flushForBackground()
        val after = try {
            client.queuedCount()
        } catch (t: Throwable) {
            return Result.retry()
        }
        return when (FlushWorkerDecision.decide(before, after)) {
            FlushWorkerOutcome.SUCCESS -> Result.success()
            FlushWorkerOutcome.FOLLOW_UP -> {
                FlushScheduler.enqueueFollowUp(applicationContext)
                Result.success()
            }
            FlushWorkerOutcome.RETRY -> Result.retry()
        }
    }
}

object FlushScheduler {
    const val UNIQUE_WORK_NAME = "openengage-flush-v1"

    private fun request() = OneTimeWorkRequestBuilder<FlushWorker>()
        .setConstraints(
            Constraints.Builder()
                .setRequiredNetworkType(NetworkType.CONNECTED)
                .build(),
        )
        .setBackoffCriteria(BackoffPolicy.EXPONENTIAL, 10, TimeUnit.SECONDS)
        .build()

    fun enqueue(context: Context) {
        try {
            WorkManager.getInstance(context.applicationContext)
                .enqueueUniqueWork(UNIQUE_WORK_NAME, ExistingWorkPolicy.KEEP, request())
        } catch (t: Throwable) {
            // WorkManager unavailable (e.g. uninitialized in tests): in-process
            // timer/connectivity flush in the client still drains the queue.
        }
    }

    fun enqueueFollowUp(context: Context) {
        try {
            WorkManager.getInstance(context.applicationContext)
                .enqueueUniqueWork(UNIQUE_WORK_NAME, ExistingWorkPolicy.APPEND_OR_REPLACE, request())
        } catch (t: Throwable) {
            // Best-effort follow-up; next trigger/worker retry still drains.
        }
    }
}
