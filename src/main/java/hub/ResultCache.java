package hub;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.function.Supplier;

@Component
@Profile("cluster")
class ResultCache {
    private final Cache<String, Jobs.Job> local = Caffeine.newBuilder()
            .maximumSize(4096).expireAfterWrite(Duration.ofMinutes(5)).build();
    private final StringRedisTemplate redis;
    private final ObjectMapper mapper;
    @Value("${hub.benchmark:false}")
    private boolean benchmark;

    ResultCache(StringRedisTemplate redis, ObjectMapper mapper) {
        this.redis = redis;
        this.mapper = mapper;
    }

    Jobs.Job lookup(String id, String mode, Supplier<Jobs.Job> database) {
        if (benchmark && mode.equals("db")) return database.get();
        if (benchmark && mode.equals("redis")) return shared(id, database);
        // Returning null from the loader leaves a changing state uncached.
        var transientResult = new Jobs.Job[1];
        var result = local.get(id, key -> {
            var job = shared(key, database);
            if (terminal(job)) return job;
            transientResult[0] = job;
            return null;
        });
        return result == null ? transientResult[0] : result;
    }

    private boolean terminal(Jobs.Job job) {
        return switch (job.state()) {
            case "SUCCEEDED", "CANCELLED", "FAILED" -> true;
            default -> false;
        };
    }

    private Jobs.Job shared(String id, Supplier<Jobs.Job> database) {
        String key = "hub:result:" + id;
        try {
            String value = redis.opsForValue().get(key);
            if (value != null) return mapper.readValue(value, Jobs.Job.class);
        } catch (DataAccessException | JsonProcessingException ignored) {
            return database.get();
        }
        var job = database.get();
        if (terminal(job)) {
            try {
                redis.opsForValue().set(key, mapper.writeValueAsString(job), Duration.ofHours(1));
            } catch (DataAccessException | JsonProcessingException ignored) {
                // Cache availability must not determine whether a completed result is readable.
            }
        }
        return job;
    }
}
