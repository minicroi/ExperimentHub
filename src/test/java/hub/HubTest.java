package hub;

import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT, properties={
        "spring.datasource.url=jdbc:h2:mem:hub;MODE=MySQL", "hub.delay=3600000"})
class HubTest {
    @Autowired TestRestTemplate client;
    @Autowired Worker worker;
    @Autowired Jobs jobs;
    @Autowired JdbcTemplate db;

    private <T> List<T> race(int count, Callable<T> action) throws Exception {
        var start = new CyclicBarrier(count);
        try (var pool = Executors.newFixedThreadPool(count)) {
            var futures = new ArrayList<Future<T>>();
            for (int i = 0; i < count; i++) {
                futures.add(pool.submit(() -> {
                    start.await(20, TimeUnit.SECONDS);
                    return action.call();
                }));
            }
            var results = new ArrayList<T>();
            for (var future : futures) results.add(future.get(30, TimeUnit.SECONDS));
            return results;
        }
    }

    @Test void duplicateHttpRequests() throws Exception {
        var input = new Jobs.Input("same", 5000, 42L);
        var responses = race(100, () -> client.postForEntity("/jobs", input, Jobs.Job.class));
        assertEquals(1, responses.stream().filter(r -> r.getStatusCode().value()==202).count());
        assertEquals(99, responses.stream().filter(r -> r.getStatusCode().value()==200).count());
        assertEquals(1, responses.stream().map(r -> r.getBody().id()).distinct().count());
        assertEquals(1, db.queryForObject("SELECT COUNT(*) FROM jobs WHERE request_key='same'", Integer.class));
        var conflict = new Jobs.Input("same", 6000, 42L);
        assertEquals(409, client.postForEntity("/jobs", conflict, String.class).getStatusCode().value());
        assertEquals(400, client.postForEntity("/jobs", new Jobs.Input("bad",0,1L), String.class)
                .getStatusCode().value());
    }

    private String create(String key) {
        return jobs.submit(new Jobs.Input(key, 100000, 42L)).getBody().id();
    }

    private void expire(String id) {
        db.update("UPDATE jobs SET lease_until=TIMESTAMPADD(SECOND,-1,CURRENT_TIMESTAMP) WHERE id=?", id);
    }

    @Test void takeover() throws Exception {
        String id = create("race");
        var winners = race(20, () -> worker.claim(id)).stream().filter(Objects::nonNull).toList();
        assertEquals(1, winners.size());
        var old = winners.getFirst();
        expire(id);
        assertFalse(worker.renew(old));
        var next = worker.claim(id);
        assertEquals(2, next.attempt());
        assertFalse(worker.finish(old, 1.0));
        worker.run(next);
        assertEquals("SUCCEEDED", jobs.get(id).state());
        assertEquals(0.5, jobs.get(id).probability(), 0.01);
    }

    @Test void cancelled() {
        String id = create("cancel");
        var old = worker.claim(id);
        client.postForEntity("/jobs/"+id+"/cancel", null, String.class);
        assertFalse(worker.finish(old, 0.0));
        assertNull(worker.claim(id));
        assertEquals("CANCELLED", jobs.get(id).state());
    }

    @Test void retryLimit() {
        String id = create("retry");
        for (int i=1; i<=3; i++) {
            assertEquals(i, worker.claim(id).attempt());
            expire(id);
        }
        assertNull(worker.claim(id));
        worker.dispatch();
        assertEquals("FAILED", jobs.get(id).state());
    }
}
