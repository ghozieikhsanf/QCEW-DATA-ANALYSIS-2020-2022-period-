# 📊 QCEW Data Analysis (2020–2022)

This repository contains an in-depth analysis of the **Quarterly Census of Employment and Wages (QCEW)** dataset covering the period from **2020 to 2022**. The project explores employment and wage trends across industries during and after the COVID-19 pandemic using Python-based data processing and visualization techniques.

---

## 📌 Project Objectives

The main goals of this project are:

* 📈 Analyze employment trends from 2020–2022
* 💰 Examine wage growth patterns across industries
* 🏭 Compare industry performance during pandemic recovery
* 📊 Generate visual insights to support data-driven decision making
* ⚙️ Demonstrate ETL and workflow automation using Python & Airflow

---

## 🗂 Repository Structure

```
├── image/                # Supporting visualizations
├── DAG.py                # Main Airflow DAG / analysis script
├── airflow_ES.yaml       # Airflow environment configuration
├── README.md             # Project documentation
```

---

## 🛠️ Tools & Technologies

* **Python**
* **Pandas** – Data manipulation
* **NumPy** – Numerical operations
* **Matplotlib / Seaborn** – Data visualization
* **Apache Airflow** – Workflow orchestration
* **YAML** – Environment configuration

---

## 📊 Dataset Information

The QCEW dataset includes:

* Quarterly employment levels
* Total wages and average weekly wages
* Industry classification (NAICS)
* Geographic breakdown (state/county/national)

The dataset is sourced from the U.S. Bureau of Labor Statistics (BLS) and represents over 95% of U.S. jobs covered by unemployment insurance programs.

---

## 🚀 How to Run the Project

### 1️⃣ Clone the Repository

```bash
git clone https://github.com/ghozieikhsanf/QCEW-DATA-ANALYSIS-2020-2022-period-
cd QCEW-DATA-ANALYSIS-2020-2022-period-
```

### 2️⃣ Install Dependencies

```bash
pip install -r requirements.txt
```

### 3️⃣ Run the Analysis Script

```bash
python DAG.py
```

If using Airflow:

* Configure environment using `airflow_ES.yaml`
* Deploy DAG to Airflow `dags/` directory

---

## 📈 Key Insights (Example – Update Based on Your Findings)

* Employment declined in 2020 due to the pandemic shock
* Strong recovery trend observed in 2021–2022
* Average wages showed steady growth across most industries
* Certain sectors demonstrated faster post-pandemic recovery

---

## 🎯 Project Highlights

* End-to-end data workflow
* Automated processing using Airflow DAG
* Cleaned and structured dataset for analysis
* Insightful visualizations for business interpretation

---

## 👨‍💻 Author

**Ghozie Ikhsan**
Data Enthusiast | Data Analyst | Business Analytics

Feel free to connect or explore more of my projects on GitHub.

---

## 📜 License

This project is licensed under the MIT License.
