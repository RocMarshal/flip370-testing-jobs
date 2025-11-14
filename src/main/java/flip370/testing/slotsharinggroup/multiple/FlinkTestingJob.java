package flip370.testing.slotsharinggroup.multiple;

import flip370.testing.slotsharinggroup.SourceFunctionWithOptionalError;
import org.apache.flink.api.common.operators.SlotSharingGroup;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.legacy.DiscardingSink;

public class FlinkTestingJob {
    public static void main(String[] args) throws Exception {
        // set scheduler
        // jobmanager.scheduler: Default or jobmanager.scheduler: Adaptive
        // set task manager load balance mode.
        // taskmanager.load-balance.mode: TASKS
        // taskmanager.numberOfTaskSlots: 2
        StreamExecutionEnvironment senv = StreamExecutionEnvironment.getExecutionEnvironment();
        senv.disableOperatorChaining();
        
        long errorInterval = 0L;
        if (args != null && args.length > 0) {
            errorInterval = Long.parseLong(args[0]);
        }

        senv
                .addSource(new SourceFunctionWithOptionalError(errorInterval))
                .setParallelism(10)
                .addSink(new DiscardingSink<>())                
                .setParallelism(20);

        SlotSharingGroup ssg2 = SlotSharingGroup.newBuilder("ssg2").setCpuCores(0.1).setManagedMemoryMB(32).setTaskHeapMemoryMB(16).setTaskOffHeapMemoryMB(16).build();
        senv
                .addSource(new SourceFunctionWithOptionalError(errorInterval))
                .slotSharingGroup(ssg2)
                .setParallelism(10)
                .addSink(new DiscardingSink<>())
                .slotSharingGroup(ssg2)
                .setParallelism(20);

        senv.execute(FlinkTestingJob.class.getSimpleName() + "-MultipleSsgs");
    }
}
