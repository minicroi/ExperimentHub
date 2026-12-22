package hub;

import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
@Profile("cluster")
class Delivery {
    private static final String QUEUE = "hub.compute";
    private final Worker worker;
    private final Jobs jobs;
    private final Slots slots;
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final RabbitTemplate broker;

    Delivery(Worker worker, Jobs jobs, Slots slots, JdbcTemplate db,
             TransactionTemplate tx, RabbitTemplate broker) {
        this.worker = worker;
        this.jobs = jobs;
        this.slots = slots;
        this.db = db;
        this.tx = tx;
        this.broker = broker;
    }

    @Bean
    static Queue computeQueue() {
        return new Queue(QUEUE, true);
    }

    record Event(String id, String job) {}

    @Scheduled(fixedDelay=100)
    void publish() throws Exception {
        var events = db.query("""
                SELECT event_id,job_id FROM outbox WHERE available<=CURRENT_TIMESTAMP(3)
                ORDER BY available LIMIT 64
                """, (row, n) -> new Event(row.getString(1),row.getString(2)));
        for (var event : events) {
            int locked = db.update("""
                    UPDATE outbox SET available=TIMESTAMPADD(SECOND,10,CURRENT_TIMESTAMP(3))
                    WHERE event_id=? AND available<=CURRENT_TIMESTAMP(3)
                    """, event.id());
            if (locked == 0) continue;
            var correlation = new CorrelationData();
            broker.convertAndSend("", QUEUE, event.job(), correlation);
            var confirm = correlation.getFuture().get(5, TimeUnit.SECONDS);
            if (confirm.isAck() && correlation.getReturned() == null) {
                db.update("DELETE FROM outbox WHERE event_id=?", event.id());
            }
        }
    }

    @RabbitListener(queues=QUEUE)
    void consume(Message message, Channel channel) throws Exception {
        long tag = message.getMessageProperties().getDeliveryTag();
        String id = new String(message.getBody(), StandardCharsets.UTF_8);
        String token = UUID.randomUUID().toString();
        try {
            while (!slots.reserve(token, "acquire")) Thread.sleep(40);
            try {
                var job = worker.claim(id);
                if (job != null) worker.execute(job, () -> slots.reserve(token, "renew"));
            } finally {
                slots.release(token);
            }
        } catch (Exception error) {
            channel.basicNack(tag, false, true);
            throw error;
        }
        channel.basicAck(tag, false);
    }

    @Scheduled(fixedDelay=1000)
    void recover() {
        var ids = db.queryForList("""
                SELECT id FROM jobs WHERE state='RUNNING' AND lease_until<=CURRENT_TIMESTAMP(3)
                LIMIT 64
                """, String.class);
        for (String id : ids) {
            tx.executeWithoutResult(status -> {
                int changed = db.update("""
                        UPDATE jobs SET state=IF(attempt>=3,'FAILED','QUEUED'),
                            failure=IF(attempt>=3,'lease expired',NULL), lease_until=NULL
                        WHERE id=? AND state='RUNNING' AND lease_until<=CURRENT_TIMESTAMP(3)
                        """, id);
                if (changed == 1 && jobs.get(id).state().equals("QUEUED")) jobs.enqueue(id);
            });
        }
    }
}
