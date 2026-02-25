# Top-K Words with Apache Flink (Java + Maven)

A simple Apache Flink streaming application that:

* Reads a live stream of text from a socket
* Computes word counts
* Outputs **Top-K words every 1-minute tumbling window**
* Allows K to be passed via command line (defaults to 5)

---

## 🏗 Architecture Overview

```
Socket Source  -->  Tokenize  -->  KeyBy(word)
                                 -->  1-min Tumbling Window
                                 -->  Reduce (count)
                                 -->  Global Window
                                 -->  Top-K Selection
                                 -->  Print Sink
```

* Window type: **Processing Time**
* Window duration: **1 minute**
* Top-K selection: Per window

---

## 📦 Requirements

* Java 11+
* Maven 3.8+
* macOS / Linux
* Netcat (`nc`) installed

---

## 🔧 Build

From project root:

```bash
mvn clean -DskipTests package
```

This creates:

```
target/flink-topwords-1.0-SNAPSHOT.jar
```

---

## ▶️ Run

### 1️⃣ Start a socket server

Open Terminal A:

```bash
nc -lk 9999
```

(If `-k` does not work on your macOS version, try:)

```bash
nc -l 9999
```

---

### 2️⃣ Run Flink Job

Open Terminal B:

#### Default (Top-5)

```bash
java -jar target/flink-topwords-1.0-SNAPSHOT.jar
```

#### Custom Top-K

```bash
java -jar target/flink-topwords-1.0-SNAPSHOT.jar localhost 9999 10
```

Arguments:

```
arg[0] = host (default: localhost)
arg[1] = port (default: 9999)
arg[2] = K    (default: 5)
```

---

## 📝 Provide Input

In Terminal A, type text and press Enter:

```
apple banana apple
banana apple orange
apple apple
```

After each 1-minute window closes, you will see output like:

```
=== Window 1708600000000 - 1708600060000 ===
#1: apple -> 5
#2: banana -> 2
#3: orange -> 1
```

---

## ⏱ Window Behavior

* Windows are **processing-time tumbling windows**
* A new window starts every minute
* Output appears only when a window closes
* If no data arrives, nothing prints

---

## 🧠 Implementation Details

* `FlatMapFunction` → Tokenizes input
* `ReduceFunction` → Aggregates counts per word
* `ProcessWindowFunction` → Attaches window metadata
* `ProcessAllWindowFunction` → Computes Top-K per window
* Uses `Duration.ofMinutes(1)` (Flink 2.x API)

---

## 🚀 Performance Notes

Current Top-K implementation:

* Collects all word counts
* Sorts entire list → O(N log N)

For production-scale workloads, consider:

* Using a **Min-Heap of size K** → O(N log K)
* Avoiding `windowAll` (single-node bottleneck)
* Using **keyed Top-K** with state

---

## 🛠 Troubleshooting

### ❌ No output appears

* Make sure you're typing input in the `nc` terminal
* Wait a full minute for the window to close
* Confirm ports match

---

## 📚 What This Demonstrates

* Flink streaming fundamentals
* Windowing
* Keyed vs global windows
* Aggregations
* Custom window processing
* Packaging a Flink job as a fat-jar

