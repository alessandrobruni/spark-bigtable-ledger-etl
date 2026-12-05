package dev.parallelledger.batch.parallel;

import java.util.List;

import org.junit.jupiter.api.Test;

import dev.parallelledger.api.LedgerComputation;

import static org.assertj.core.api.Assertions.assertThat;

class ExecutionPolicyTest {

    private static final long GB = 1024L * 1024 * 1024;

    private final RunTracker tracker = new RunTracker();
    private final FakeComputation light1 = FakeComputation.quick("light-1", 1, tracker);
    private final FakeComputation medium = FakeComputation.quick("medium", 2, tracker);
    private final FakeComputation light2 = FakeComputation.quick("light-2", 1, tracker);
    private final FakeComputation heavy = FakeComputation.quick("heavy", 3, tracker);
    private final List<LedgerComputation> all = List.of(light1, medium, light2, heavy);

    @Test
    void parallelPlanStartsTheHeaviestFirst() {
        ExecutionPolicy policy = new ExecutionPolicy(new OrchestrationProperties(3, 2048, false), 8 * GB);

        ExecutionPlan plan = policy.plan(all);

        assertThat(plan.parallel()).isTrue();
        assertThat(plan.maxConcurrent()).isEqualTo(3);
        // Same weight: the sort is stable, so light-1 stays before light-2 as in the input.
        assertThat(plan.order()).containsExactly(heavy, medium, light1, light2);
    }

    @Test
    void limitIsNeverAboveTheNumberOfComputations() {
        ExecutionPolicy policy = new ExecutionPolicy(new OrchestrationProperties(3, 2048, false), 8 * GB);

        ExecutionPlan plan = policy.plan(List.of(light1, heavy));

        assertThat(plan.maxConcurrent()).isEqualTo(2);
    }

    @Test
    void smallHeapRunsInSeriesLightestFirst() {
        ExecutionPolicy policy = new ExecutionPolicy(new OrchestrationProperties(3, 2048, false), 1 * GB);

        ExecutionPlan plan = policy.plan(all);

        assertThat(plan.parallel()).isFalse();
        assertThat(plan.maxConcurrent()).isEqualTo(1);
        assertThat(plan.order()).containsExactly(light1, light2, medium, heavy);
        assertThat(plan.reason()).contains("heap");
    }

    @Test
    void forceSerialWinsEvenWithALotOfMemory() {
        ExecutionPolicy policy = new ExecutionPolicy(new OrchestrationProperties(3, 2048, true), 8 * GB);

        ExecutionPlan plan = policy.plan(all);

        assertThat(plan.maxConcurrent()).isEqualTo(1);
        assertThat(plan.reason()).isEqualTo("forced by configuration");
    }
}
