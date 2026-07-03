package kafkacluster.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Консольный producer: раз в 3 секунды пишет в топик {@code msgtopic}
 * сообщение вида {"id":"N", "time":"CURTIME"}.
 * <p>
 * N   — целое число с автоинкрементом.
 * CURTIME — текущее время в формате ISO-8601.
 */
public class ProducerApp {

    private static final String TOPIC = "msgtopic";
    private static final long INTERVAL_MS = 3_000L;

    private static final String DEFAULT_HOST = "localhost";
    private static final String DEFAULT_PORT = "9092";

    public static void main(String[] args) {
        // Адрес брокера задаётся аргументами командной строки --host и --port,
        // что позволяет подключать producer к разным кластерам Kafka.
        // По умолчанию — локальный кластер из kafkacluster-docker (localhost:9092).
        String host = getArg(args, "--host", DEFAULT_HOST);
        String port = getArg(args, "--port", DEFAULT_PORT);
        String bootstrapServers = host + ":" + port;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "kafkacluster-producer");

        System.out.println("Producer запущен. Брокер: " + bootstrapServers + ", топик: " + TOPIC);
        System.out.println("Отправка сообщений раз в " + (INTERVAL_MS / 1000) + " сек. Остановка — Ctrl+C.");

        // Флаг для корректного завершения по Ctrl+C.
        AtomicBoolean running = new AtomicBoolean(true);

        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                running.set(false);
                System.out.println("\nЗавершение работы producer...");
            }));

            long id = 1;
            while (running.get()) {
                String time = OffsetDateTime.now().format(DateTimeFormatter.ISO_OFFSET_DATE_TIME);
                String message = String.format("{\"id\":\"%d\", \"time\":\"%s\"}", id, time);

                ProducerRecord<String, String> record =
                        new ProducerRecord<>(TOPIC, String.valueOf(id), message);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Ошибка отправки: " + exception.getMessage());
                    } else {
                        System.out.printf("Отправлено -> partition=%d offset=%d : %s%n",
                                metadata.partition(), metadata.offset(), message);
                    }
                });

                id++;

                try {
                    Thread.sleep(INTERVAL_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }

            producer.flush();
        }

        System.out.println("Producer остановлен.");
    }

    /**
     * Читает значение аргумента командной строки в форматах
     * {@code --name value} и {@code --name=value}. Если аргумент не задан,
     * возвращает значение по умолчанию.
     */
    private static String getArg(String[] args, String name, String defaultValue) {
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.equals(name) && i + 1 < args.length) {
                return args[i + 1];
            }
            if (arg.startsWith(name + "=")) {
                return arg.substring(name.length() + 1);
            }
        }
        return defaultValue;
    }
}
