package hub;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;
import java.util.List;

@Component
@Profile("cluster")
class Slots {
    private static final String KEY = "hub:slots";
    private static final DefaultRedisScript<Long> RESERVE = new DefaultRedisScript<>("""
            local clock = redis.call('TIME')
            local now = clock[1]*1000 + math.floor(clock[2]/1000)
            redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
            if ARGV[3] == 'renew' then
                if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then return 0 end
            elseif redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[2]) then
                return 0
            end
            redis.call('ZADD', KEYS[1], now+15000, ARGV[1])
            redis.call('PEXPIRE', KEYS[1], 16000)
            return 1
            """, Long.class);
    private final StringRedisTemplate redis;
    @Value("${hub.capacity:2}")
    private int capacity;

    Slots(StringRedisTemplate redis) {
        this.redis = redis;
    }

    boolean reserve(String token, String action) {
        return Long.valueOf(1).equals(redis.execute(RESERVE, List.of(KEY),
                token, String.valueOf(capacity), action));
    }

    void release(String token) {
        redis.opsForZSet().remove(KEY, token);
    }
}
