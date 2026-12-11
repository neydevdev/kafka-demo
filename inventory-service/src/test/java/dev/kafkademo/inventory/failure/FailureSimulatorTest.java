package dev.kafkademo.inventory.failure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class FailureSimulatorTest {

    private final FailureSimulator simulator = new FailureSimulator();

    @Test
    void startsOffAndNeverFails() {
        assertThat(simulator.mode()).isEqualTo(FailureMode.OFF);
        assertThatCode(() -> simulator.beforeProcessing("evt-1")).doesNotThrowAnyException();
    }

    @Test
    void transientFailsTheFirstTwoAttemptsOfEachEvent() {
        simulator.setMode(FailureMode.TRANSIENT);

        assertThatThrownBy(() -> simulator.beforeProcessing("evt-1"))
                .isInstanceOf(TransientProcessingException.class)
                .hasMessageContaining("attempt 1");
        assertThatThrownBy(() -> simulator.beforeProcessing("evt-1"))
                .hasMessageContaining("attempt 2");
        assertThatCode(() -> simulator.beforeProcessing("evt-1")).doesNotThrowAnyException();
        assertThatThrownBy(() -> simulator.beforeProcessing("evt-2"))
                .hasMessageContaining("attempt 1");
    }

    @Test
    void alwaysFailNeverLetsAnEventThrough() {
        simulator.setMode(FailureMode.ALWAYS_FAIL);

        for (int attempt = 1; attempt <= 5; attempt++) {
            assertThatThrownBy(() -> simulator.beforeProcessing("evt-1"))
                    .isInstanceOf(TransientProcessingException.class);
        }
    }

    @Test
    void changingTheModeStartsTheAttemptCountAgain() {
        simulator.setMode(FailureMode.TRANSIENT);
        assertThatThrownBy(() -> simulator.beforeProcessing("evt-1"))
                .hasMessageContaining("attempt 1");

        simulator.setMode(FailureMode.TRANSIENT);

        assertThatThrownBy(() -> simulator.beforeProcessing("evt-1"))
                .hasMessageContaining("attempt 1");
    }
}
