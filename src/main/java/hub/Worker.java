package hub;

import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class Worker {
    private final JdbcTemplate db;
    private final Jobs jobs;
    private final Semaphore slots;
    private final ExecutorService pool;
    private static final String VALID = """
            WHERE id=? AND state='RUNNING' AND attempt=? AND lease_until>CURRENT_TIMESTAMP(3)
            """;

    Worker(JdbcTemplate db, Jobs jobs, @Value("${hub.parallelism:4}") int parallelism) {
        this.db = db;
        this.jobs = jobs;
        slots = new Semaphore(parallelism);
        pool = Executors.newFixedThreadPool(parallelism);
    }

    @Value("${hub.queue:false}")
    private boolean queued;

    @Scheduled(initialDelayString="${hub.delay:0}", fixedDelayString="${hub.poll:250}")
    void dispatch() {
        if (queued || slots.availablePermits() == 0) return;
        db.update("""
                UPDATE jobs SET state='FAILED', failure='lease expired', lease_until=NULL
                WHERE state='RUNNING' AND attempt>=3 AND lease_until<=CURRENT_TIMESTAMP(3)
                """);
        var ids = db.queryForList("""
                SELECT id FROM jobs WHERE state='QUEUED'
                OR (state='RUNNING' AND lease_until<=CURRENT_TIMESTAMP(3) AND attempt<3)
                ORDER BY created, id LIMIT ?
                """, String.class, slots.availablePermits());
        for (String id : ids) {
            if (!slots.tryAcquire()) break;
            pool.execute(() -> {
                try {
                    var job = claim(id);
                    if (job != null) run(job);
                } finally {
                    slots.release();
                }
            });
        }
    }

    Jobs.Job claim(String id) {
        // Compare the observed generation even if a delayed worker resumes after takeover.
        var before = jobs.get(id);
        int updated = db.update("""
                UPDATE jobs SET state='RUNNING', attempt=attempt+1,
                    lease_until=TIMESTAMPADD(SECOND, 15, CURRENT_TIMESTAMP(3))
                WHERE id=? AND attempt=? AND attempt<3 AND (state='QUEUED'
                    OR (state='RUNNING' AND lease_until<=CURRENT_TIMESTAMP(3)))
                """, id, before.attempt());
        if (updated == 0) return null;
        return new Jobs.Job(id, before.trials(), before.seed(), "RUNNING", before.attempt()+1, null, null);
    }

    boolean renew(Jobs.Job job) {
        return db.update("UPDATE jobs SET lease_until=TIMESTAMPADD(SECOND,15,CURRENT_TIMESTAMP(3)) "
                + VALID, job.id(), job.attempt()) == 1;
    }

    boolean finish(Jobs.Job job, double probability) {
        return db.update("UPDATE jobs SET state='SUCCEEDED', probability=?, lease_until=NULL "
                + VALID, probability, job.id(), job.attempt()) == 1;
    }

    void run(Jobs.Job job) {
        execute(job, () -> true);
    }

    void execute(Jobs.Job job, java.util.function.BooleanSupplier keepSlot) {
        var random = new SplittableRandom(job.seed());
        int successes = 0;
        for (int i = 0; i < job.trials(); i++) {
            if (i % 100000 == 0 && (Thread.currentThread().isInterrupted() || !keepSlot.getAsBoolean() || !renew(job))) return;
            int position = 5;
            while (position > 0 && position < 10) {
                position += random.nextBoolean() ? 1 : -1;
            }
            if (position == 10) successes++;
        }
        finish(job, successes / (double) job.trials());
    }

    @PreDestroy
    void stop() {
        pool.shutdownNow();
    }
}
