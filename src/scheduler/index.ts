import { config } from '../config.js';
import { logger } from '../logger.js';
import { countPending } from '../db/clips.js';
import { isRunning, retryPendingUploads, runPipeline } from '../pipeline.js';
import { maybeContinueBackfill } from '../jobs.js';

export function startScheduler(): void {
  // Deferred uploads retry on their own. Hourly is fine: quota resets daily and the
  // per-reel backoff decides what is actually due.
  const retries = setInterval(
    () => {
      void retryPendingUploads().then(
        (n) => {
          if (n > 0) logger.info({ uploaded: n }, 'retried deferred uploads');
          // Uploading frees capacity, so check straight after whether the history scan
          // can pick up where the quota stopped it.
          maybeContinueBackfill();
        },
        (err) => logger.error({ err: (err as Error).message }, 'upload retry sweep failed'),
      );
    },
    60 * 60_000,
  );
  retries.unref();

  logger.info('scheduler started');
}

/**
 * Fires a reel whenever the queue holds a full one. Called after each accepted clip
 * and once at boot, so a queue that filled while the bot was down, or while a previous
 * reel was compiling, does not sit there waiting for the next clip to arrive.
 *
 * Loops while there is still a full reel left after a successful run. A failed run
 * deliberately stops the loop: its clips are back in the queue, and retrying at once
 * against a broken ffmpeg or a full disk would just spin.
 */
export async function maybeRunOnThreshold(): Promise<void> {
  while (!isRunning()) {
    const pending = countPending();
    if (pending < config.trigger.maxClips) {
      logger.debug({ pending, threshold: config.trigger.maxClips }, 'below threshold');
      return;
    }

    logger.info({ pending }, 'threshold reached');
    const res = await runPipeline('threshold').catch((err) => {
      logger.error({ err: (err as Error).message }, 'threshold run failed');
      return null;
    });
    if (!res || res.status === 'busy' || res.status === 'skipped') return;
  }
}
