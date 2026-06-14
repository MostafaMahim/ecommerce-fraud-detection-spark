# E-Commerce Fraud Detection using Spark Structured Streaming

**Course:** ENGR 5785G — Real-Time Data Analytics for IoT  
**Scenario:** C — E-Commerce Fraud Detection (Session Window)  
**Dataset:** Online Retail II (UCI Machine Learning Repository)

---

## What This Project Does

This pipeline detects **fraudulent behavior** in an e-commerce clickstream:
- Groups customer events into **sessions** (30-minute inactivity gap)
- Flags customers who add **more than 5 items to cart** but make **zero purchases** in a session
- Fires a real-time **FRAUD ALERT** with customer ID and session timestamps

---

## Project Structure

```
ecommerce-fraud-detection-spark/
├── fraud_detection.py          # Main Spark Structured Streaming job
├── fraud_detection_colab.ipynb # Google Colab notebook (easy to run)
├── ecommerce_data.csv          # Dataset (50,000 rows from Online Retail II)
├── data/                       # Streaming input folder (auto-created)
└── README.md
```

---

## How to Run (Google Colab — Recommended)

### Step 1: Open the Notebook
Upload `fraud_detection_colab.ipynb` to [Google Colab](https://colab.research.google.com)

### Step 2: Run All Cells in Order
Each cell is numbered and labelled. Run them top to bottom.

### Step 3: Upload the Dataset
When prompted in **Cell 3**, upload `ecommerce_data.csv`

### Step 4: Watch the Alerts
In the last cell, fraud alerts will print to the console like this:

```
-------------------------------------------
Batch: 1
-------------------------------------------
+----------+-------------------+-------------------+---------+---------+--------------------------------------------+
|CustomerID|session_start      |session_end        |cart_adds|purchases|alert                                       |
+----------+-------------------+-------------------+---------+---------+--------------------------------------------+
|13085     |2009-12-01 07:45:00|2009-12-01 08:15:00|8        |0        |FRAUD ALERT: Cart-without-purchase detected |
+----------+-------------------+-------------------+---------+---------+--------------------------------------------+
```

---

## How to Run (Local Machine)

### Prerequisites
```bash
pip install pyspark
# Java 8 or 11 must be installed
```

### Run
```bash
# 1. Put ecommerce_data.csv into a folder called data/
mkdir data
cp ecommerce_data.csv data/

# 2. Run the job
python fraud_detection.py
```

---

## Written Explanation

### Why Session Window?

A **session window** is the most natural fit for fraud detection in e-commerce. Unlike tumbling or sliding windows that split time into fixed intervals regardless of user activity, a session window **groups events by user behavior** — it stays open as long as the user is active and closes after 30 minutes of inactivity.

This matters because fraudulent bots don't follow a fixed schedule. They burst with activity (adding many items to cart rapidly) then go quiet. A session window captures exactly one "shopping session" per customer, making it easy to detect the pattern: many cart additions, zero purchases.

### Where Does the Pipeline Require State?

The pipeline requires **stateful processing** in two places:

1. **Session Window Aggregation** — Spark must keep track of all events per customer across multiple micro-batches until the session closes (30 minutes of inactivity). This state is stored in Spark's internal state store.

2. **Watermark** — The `withWatermark("event_time", "30 minutes")` tells Spark how long to wait for late-arriving data before finalizing a session. Spark holds state in memory until the watermark passes, then emits the final result and clears old state.

Without state, Spark could not group events across multiple file batches into a single coherent session.

---

## Dataset

- **Source:** [UCI Online Retail II Dataset](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
- **Rows used:** 50,000 (from Year 2009-2010 sheet)
- **Key columns:** Invoice, CustomerID, InvoiceDate, Quantity, Price

---

## Alert Logic

| Condition | Meaning |
|-----------|---------|
| `cart_adds > 5` | Customer added more than 5 items in a session |
| `purchases == 0` | No completed purchase in that session |
| Both true → | **FRAUD ALERT fired** |
