package hub;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.DataClassRowMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.transaction.support.TransactionTemplate;
import java.util.Optional;
import java.util.List;
import java.util.UUID;
import static org.springframework.http.HttpStatus.*;

@RestController
@RequestMapping("/jobs")
public class Jobs {
    record Input(@Pattern(regexp="[a-z0-9_-]{1,80}") @NotNull String key,
                 @Min(1) @Max(10000000) int trials, @NotNull Long seed) {}
    record Job(String id, int trials, long seed, String state, int attempt,
               Double probability, String failure) {}

    private final JdbcTemplate db;
    private final DataClassRowMapper<Job> mapper = new DataClassRowMapper<>(Job.class);

    @org.springframework.beans.factory.annotation.Value("${hub.queue:false}")
    private boolean queued;
    private final TransactionTemplate tx;
    private final Optional<ResultCache> cache;

    Jobs(JdbcTemplate db, TransactionTemplate tx, Optional<ResultCache> cache) {
        this.tx = tx;
        this.cache = cache;
        this.db = db;
    }

    @PostMapping
    ResponseEntity<Job> submit(@Valid @RequestBody Input input) {
        String id = UUID.randomUUID().toString();
        try {
            tx.executeWithoutResult(status -> {
                db.update("INSERT INTO jobs(id, request_key, trials, seed, state) VALUES(?,?,?,?,'QUEUED')",
                        id, input.key(), input.trials(), input.seed());
                if (queued) enqueue(id);
            });
        } catch (DuplicateKeyException duplicate) {
            Job existing = db.queryForObject("SELECT * FROM jobs WHERE request_key=?", mapper, input.key());
            if (existing.trials() != input.trials() || existing.seed() != input.seed()) {
                throw new ResponseStatusException(CONFLICT, "Key already used with different parameters");
            }
            return ResponseEntity.ok(existing);
        }
        return ResponseEntity.status(ACCEPTED).body(get(id));
    }

    void enqueue(String id) {
        db.update("INSERT INTO outbox(event_id, job_id) VALUES(?,?)", UUID.randomUUID().toString(), id);
    }

    @GetMapping("/{id}")
    Job read(@PathVariable String id,
             @RequestHeader(value="X-Benchmark", defaultValue="") String mode) {
        if (cache.isEmpty()) return get(id);
        return cache.get().lookup(id, mode, () -> get(id));
    }

    Job get(String id) {
        return db.query("SELECT * FROM jobs WHERE id=?", mapper, id).stream()
                .findFirst().orElseThrow(() -> new ResponseStatusException(NOT_FOUND));
    }

    @GetMapping
    List<Job> recent() {
        return db.query("SELECT * FROM jobs ORDER BY created DESC, id LIMIT 50", mapper);
    }

    @PostMapping("/{id}/cancel")
    Job cancel(@PathVariable String id) {
        db.update("""
                UPDATE jobs SET state='CANCELLED', lease_until=NULL
                WHERE id=? AND state IN ('QUEUED','RUNNING')
                """, id);
        return get(id);
    }
}
