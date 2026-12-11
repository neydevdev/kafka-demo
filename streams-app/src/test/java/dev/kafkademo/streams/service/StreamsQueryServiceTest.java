package dev.kafkademo.streams.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import dev.kafkademo.streams.exception.StoreNotReadyException;
import java.time.Clock;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;

class StreamsQueryServiceTest {

    private final StreamsBuilderFactoryBean factoryBean = mock(StreamsBuilderFactoryBean.class);
    private final StreamsQueryService service =
            new StreamsQueryService(factoryBean, Clock.systemUTC());

    @Test
    void storeIsNotQueryableBeforeStart() {
        assertThatThrownBy(() -> service.recentCountryStats(5))
                .isInstanceOf(StoreNotReadyException.class)
                .hasMessageContaining("NOT_STARTED");
    }

    @Test
    void storeIsNotQueryableWhileRebalancing() {
        KafkaStreams streams = mock(KafkaStreams.class);
        when(streams.state()).thenReturn(KafkaStreams.State.REBALANCING);
        when(factoryBean.getKafkaStreams()).thenReturn(streams);

        assertThatThrownBy(() -> service.recentCountryStats(5))
                .isInstanceOf(StoreNotReadyException.class)
                .hasMessageContaining("REBALANCING");
    }

    @Test
    void describesTheTopologyEvenBeforeStart() {
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream("in").to("out");
        when(factoryBean.getTopology()).thenReturn(builder.build());

        assertThat(service.topology().state()).isEqualTo("NOT_STARTED");
        assertThat(service.topology().description()).contains("KSTREAM-SOURCE");
    }
}
