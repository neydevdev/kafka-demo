package dev.kafkademo.streams.service;

import dev.kafkademo.events.avro.CountryStats;
import dev.kafkademo.streams.dto.CountryStatsResponse;
import dev.kafkademo.streams.dto.CountryWindowResponse;
import dev.kafkademo.streams.dto.TopologyResponse;
import dev.kafkademo.streams.exception.StoreNotReadyException;
import dev.kafkademo.streams.topology.OrderEnrichmentTopology;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

/**
 * Interactive queries: the app answers from its own state store. With several instances each holds
 * only its partitions' share; this demo runs one, so it holds everything.
 */
@Service
public class StreamsQueryService {

    private final StreamsBuilderFactoryBean factoryBean;
    private final Clock clock;

    public StreamsQueryService(StreamsBuilderFactoryBean factoryBean, Clock clock) {
        this.factoryBean = factoryBean;
        this.clock = clock;
    }

    public CountryStatsResponse recentCountryStats(int minutes) {
        KafkaStreams streams = runningStreams();
        ReadOnlyWindowStore<String, CountryStats> store =
                streams.store(
                        StoreQueryParameters.fromNameAndType(
                                OrderEnrichmentTopology.COUNTRY_STATS_STORE,
                                QueryableStoreTypes.windowStore()));
        Instant to = clock.instant();
        Instant from = to.minus(Duration.ofMinutes(minutes));
        List<CountryWindowResponse> windows = CountryStatsReader.read(store, from, to);
        return new CountryStatsResponse(from, to, windows.size(), windows);
    }

    public TopologyResponse topology() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        String state = streams == null ? "NOT_STARTED" : streams.state().name();
        return new TopologyResponse(state, factoryBean.getTopology().describe().toString());
    }

    private KafkaStreams runningStreams() {
        KafkaStreams streams = factoryBean.getKafkaStreams();
        if (streams == null) {
            throw new StoreNotReadyException("NOT_STARTED");
        }
        if (streams.state() != KafkaStreams.State.RUNNING) {
            throw new StoreNotReadyException(streams.state().name());
        }
        return streams;
    }
}
