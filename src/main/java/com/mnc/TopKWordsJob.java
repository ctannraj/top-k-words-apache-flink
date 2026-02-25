package com.mnc;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.AllWindowedStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class TopKWordsJob {

    public static void main(String[] args) throws Exception {
        final String host = (args.length > 0) ? args[0] : "localhost";
        final int port = (args.length > 1) ? Integer.parseInt(args[1]) : 9999;
        final int K = (args.length > 2) ? Integer.parseInt(args[2]) : 10;

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 1) Read lines from a socket (type words into: nc -lk 9999)
        DataStream<String> lines = env.socketTextStream(host, port);

        // 2) Tokenize to (word, 1)
        DataStream<Tuple2<String, Integer>> wordOnes = lines.flatMap(new Tokenizer());

        // 3) Count per word per 1-minute tumbling window
        DataStream<WordCount> perWordPerMinute =
                wordOnes
                        .keyBy(t -> t.f0) // key selector lambda is fine; output type stays the same
                        .window(TumblingProcessingTimeWindows.of(Duration.ofMinutes(1)))
                        .reduce(new SumCounts(), new ToWordCount());

        // 4) Compute top-K words globally for each 1-minute window
        AllWindowedStream<WordCount, TimeWindow> all =
                perWordPerMinute.windowAll(TumblingProcessingTimeWindows.of(Duration.ofMinutes(1)));

        DataStream<String> topK = all.process(new TopKPerWindow(K));

        topK.print();

        env.execute("Top-K Words per 1-Minute Window (Processing Time)");
    }

    /** Splits each line into lowercase words, emits (word, 1). */
    public static class Tokenizer implements FlatMapFunction<String, Tuple2<String, Integer>> {
        @Override
        public void flatMap(String value, Collector<Tuple2<String, Integer>> out) {
            if (value == null) return;
            String[] tokens = value.toLowerCase().split("\\W+");
            for (String t : tokens) {
                if (t != null && !t.isBlank()) {
                    out.collect(Tuple2.of(t, 1));
                }
            }
        }
    }

    /** Sums counts for the same word within a window. */
    public static class SumCounts implements ReduceFunction<Tuple2<String, Integer>> {
        @Override
        public Tuple2<String, Integer> reduce(Tuple2<String, Integer> a, Tuple2<String, Integer> b) {
            return Tuple2.of(a.f0, a.f1 + b.f1);
        }
    }

    /** Converts reduced (word,count) into a WordCount record annotated with window boundaries. */
    public static class ToWordCount
            extends ProcessWindowFunction<Tuple2<String, Integer>, WordCount, String, TimeWindow> {
        @Override
        public void process(
                String key,
                Context ctx,
                Iterable<Tuple2<String, Integer>> elements,
                Collector<WordCount> out) {
            Tuple2<String, Integer> r = elements.iterator().next();
            out.collect(new WordCount(r.f0, r.f1, ctx.window().getStart(), ctx.window().getEnd()));
        }
    }

    /** POJO for windowed word counts (Flink-friendly). */
    public static class WordCount {
        public String word;
        public int count;
        public long windowStart;
        public long windowEnd;

        // Required no-arg constructor for Flink POJO
        public WordCount() {}

        public WordCount(String word, int count, long windowStart, long windowEnd) {
            this.word = word;
            this.count = count;
            this.windowStart = windowStart;
            this.windowEnd = windowEnd;
        }
    }

    /** For each window, picks the top 2 words by count and prints them. */
    public static class TopKPerWindow extends ProcessAllWindowFunction<WordCount, String, TimeWindow> {

        private final int K;

        TopKPerWindow(int K) {
            this.K = K;
        }

        @Override
        public void process(Context ctx, Iterable<WordCount> elements, Collector<String> out) {
            List<WordCount> list = new ArrayList<>();
            for (WordCount wc : elements) {
                list.add(wc);
            }

            list.sort(Comparator.comparingInt((WordCount wc) -> wc.count).reversed());

            StringBuilder sb = new StringBuilder();
            sb.append("\n=== Window ")
                    .append(ctx.window().getStart())
                    .append(" - ")
                    .append(ctx.window().getEnd())
                    .append(" (epoch ms), ")
                    .append(String.format(" Top %d words ===\n", K));

            int n = Math.min(K, list.size());
            for (int i = 0; i < n; i++) {
                WordCount wc = list.get(i);
                sb.append("#").append(i + 1).append(": ").append(wc.word).append(" -> ").append(wc.count).append("\n");
            }
            if (n == 0) sb.append("(no data)\n");

            out.collect(sb.toString());
        }
    }
}