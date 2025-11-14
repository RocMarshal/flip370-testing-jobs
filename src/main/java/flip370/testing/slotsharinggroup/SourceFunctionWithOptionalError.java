package flip370.testing.slotsharinggroup;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.source.legacy.RichParallelSourceFunction;

public class SourceFunctionWithOptionalError extends RichParallelSourceFunction<String> {

    private final long manualErrorInterval;
    private volatile boolean running = true;
    private long udfStartMillis;

    public SourceFunctionWithOptionalError(long manualErrorInterval) {
        this.manualErrorInterval = manualErrorInterval;
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        udfStartMillis = System.currentTimeMillis();
    }

    @Override
    public void run(SourceContext<String> sourceContext) throws Exception {
        while (running) {
            Thread.sleep(100L);
            int subtaskIndex = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            if (subtaskIndex == 0 && manualErrorInterval > 0 && System.currentTimeMillis() - udfStartMillis > manualErrorInterval) {
                throw new RuntimeException("Manual error");
            } else {
                sourceContext.collect("xxx");
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }
}
