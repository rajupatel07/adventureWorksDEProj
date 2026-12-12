<div align="center">

# 🚴‍♂️ AdventureWorks — Azure End-to-End Data Engineering Project

### *From raw GitHub CSVs ➜ to analytics-ready Gold tables, fully on Azure* ☁️

![Azure](https://img.shields.io/badge/Microsoft_Azure-0089D6?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Data Factory](https://img.shields.io/badge/Azure_Data_Factory-0078D4?style=for-the-badge&logo=azuredevops&logoColor=white)
![ADLS Gen2](https://img.shields.io/badge/ADLS_Gen2-3A96DD?style=for-the-badge&logo=microsoftazure&logoColor=white)
![Databricks](https://img.shields.io/badge/Azure_Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Synapse](https://img.shields.io/badge/Synapse_Analytics-005BA1?style=for-the-badge&logo=microsoftazure&logoColor=white)
![GitHub](https://img.shields.io/badge/Source-GitHub-181717?style=for-the-badge&logo=github&logoColor=white)

</div>

---

## 📖 Table of Contents

- [✨ Project Overview](#-project-overview)
- [🏗️ Architecture](#️-architecture)
- [🧰 Tech Stack & Azure Resources](#-tech-stack--azure-resources)
- [📦 Dataset](#-dataset)
- [🥉 Phase 1 — Bronze: Dynamic Ingestion with ADF](#-phase-1--bronze-dynamic-ingestion-with-adf)
- [🥈 Phase 2 — Silver: Transformation with Databricks](#-phase-2--silver-transformation-with-databricks)
- [🥇 Phase 3 — Gold: Serving with Synapse Analytics](#-phase-3--gold-serving-with-synapse-analytics)
- [🔐 Security & Access](#-security--access)
- [🎯 Key Learnings](#-key-learnings)
- [🙏 Credits](#-credits)

---

## ✨ Project Overview

> 💡 **Goal:** Build a production-style, **metadata-driven** data pipeline on Microsoft Azure that ingests the **AdventureWorks** dataset from GitHub, cleans and enriches it, and serves it as **analytics-ready tables** — following the **Medallion Architecture** 🥉 ➜ 🥈 ➜ 🥇.

| 🔢 Stage | 🛠️ Tool | 🎯 Purpose |
|:---:|:---:|:---|
| 🌐 **Source** | GitHub (HTTP) | Raw AdventureWorks CSV files |
| 🥉 **Bronze** | Azure Data Factory ➜ ADLS Gen2 | Raw data landed *as-is*, one folder per dataset |
| 🥈 **Silver** | Azure Databricks (PySpark) | Cleaned, typed & enriched data stored as **Parquet** |
| 🥇 **Gold** | Azure Synapse Analytics (Serverless SQL) | Views & External Tables ready for reporting |

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A[🌐 GitHub<br/>Raw CSV Files] -->|HTTP Linked Service| B[🏭 Azure Data Factory<br/>Lookup ➜ ForEach ➜ Copy]
    J[📄 Parameter JSON<br/>in ADLS] -.->|Lookup reads| B
    B --> C[(🥉 Bronze<br/>ADLS Gen2)]
    C -->|Unity Catalog<br/>External Location| D[🧱 Azure Databricks<br/>PySpark Transformations]
    D --> E[(🥈 Silver<br/>Parquet)]
    E -->|Managed Identity<br/>OPENROWSET| F[🔷 Synapse Serverless SQL<br/>Views + External Tables]
    F --> G[(🥇 Gold<br/>Analytics Ready)]
```

```
 ┌──────────┐    ┌──────────────────┐    ┌──────────┐    ┌──────────────┐    ┌──────────┐    ┌──────────────┐    ┌──────────┐
 │ 🌐 GitHub │ ─► │ 🏭 Data Factory   │ ─► │ 🥉 BRONZE │ ─► │ 🧱 Databricks │ ─► │ 🥈 SILVER │ ─► │ 🔷 Synapse    │ ─► │ 🥇 GOLD   │
 │   (CSV)  │    │ (dynamic copy)   │    │  (raw)   │    │  (PySpark)   │    │ (parquet)│    │ (serverless) │    │ (tables) │
 └──────────┘    └──────────────────┘    └──────────┘    └──────────────┘    └──────────┘    └──────────────┘    └──────────┘
```

---

## 🧰 Tech Stack & Azure Resources

All resources live inside one resource group: **`rg_awProject`** 📁

| 🧩 Resource | 🏷️ Name | ⚙️ Role |
|:---|:---|:---|
| 🏭 Azure Data Factory | `rs-adf-awProject` | Orchestration & dynamic ingestion |
| 🗄️ ADLS Gen2 Storage | `rs0adls0awproject` | Data Lake with `bronze` · `silver` · `gold` containers + parameter JSON |
| 🧱 Azure Databricks | Databricks Workspace + Access Connector | PySpark transformations (Bronze ➜ Silver) |
| 🔷 Azure Synapse Analytics | Serverless SQL Pool | Gold layer — views & external tables |

---

## 📦 Dataset

📂 Source: [`rajupatel07/adventureWorksDEProj/Data`](https://github.com/rajupatel07/adventureWorksDEProj/tree/main/Data)

| 📄 Dataset | 📝 Description |
|:---|:---|
| 📅 Calendar | Date dimension |
| 👤 Customers | Customer details |
| 🗂️ Product Categories | Top-level product categories |
| 🧾 Product Subcategories | Product subcategories |
| 🚲 Products | Product master data |
| ↩️ Returns | Product returns |
| 💰 Sales 2015 · 2016 · 2017 | Sales transactions (3 yearly files) |
| 🌍 Territories | Sales territories / regions |

---

## 🥉 Phase 1 — Bronze: Dynamic Ingestion with ADF

> 🎯 *Ingest **all** files with **one** pipeline — no hard-coding!*

### 🔗 Linked Services
- 🌐 **HTTP** ➜ base URL pointing to the GitHub raw data
- 🗄️ **ADLS Gen2** ➜ destination data lake

### 🧾 Metadata-Driven Parameter File
A JSON file stored in ADLS drives the whole pipeline 👇

```json
[
  {
    "p_rel_url": "<relative url of the file on GitHub>",
    "p_sink_folder": "<folder name in bronze>",
    "p_sink_file": "<file name in bronze>"
  }
]
```

### ⚙️ Pipeline Flow

```
 🔍 Lookup (read JSON)  ──✅ on success──►  🔁 ForEach (each file)
                                                │
                                                └──► 📥 Copy Data
                                                       ├─ Source : HTTP  ➜ @item().p_rel_url
                                                       └─ Sink   : ADLS  ➜ @item().p_sink_folder / @item().p_sink_file
```

✅ **Result:** every dataset lands in its **own folder** inside the `bronze` container.

---

## 🥈 Phase 2 — Silver: Transformation with Databricks

> 🎯 *Clean, type, and enrich the raw data using PySpark.*

📓 Notebook: **`aw_project/silver_layer`**

### 🔄 Transformations Applied

| 📄 Dataset | 🛠️ Transformation |
|:---|:---|
| 📅 Calendar | ➕ Added `month` and `year` columns |
| 👤 Customers | 🔗 Built `FullName` by concatenating name parts |
| 🚲 Products | ✂️ Split `ProductSKU` & `ProductName` to keep the key part |
| 💰 Sales | 📆 `StockDate` ➜ timestamp · 🔤 `OrderNumber` `SO48797` ➜ `SO-48797` · ✖️ `TotalProducs = OrderQuantity × OrderLineItem` |
| 🗂️ Others | 📋 Read & written as-is to Silver |

- 📚 The three sales files are read together with a wildcard path: `AdventureWorks_Sales*`
- 💾 All outputs are written to the `silver` container in **Parquet** format
- 📊 Quick sales analysis (e.g. orders per day) performed in the notebook

---

## 🥇 Phase 3 — Gold: Serving with Synapse Analytics

> 🎯 *Expose Silver data as queryable SQL objects — no data movement needed!*

### 🪜 Steps
1. 🔗 Connected **Synapse ➜ ADLS** using **Managed Identity**
2. 🗝️ Created a **Master Key** in the serverless database
3. 🗃️ Created the **`gold`** schema
4. 👁️ Built a **view** on each Silver folder using `OPENROWSET`
5. 🧱 Built **External Tables** using:
   - 🔐 Database Scoped **Credential**
   - 📍 External **Data Source**
   - 📄 External **File Format** (Parquet)

```
 🥈 silver/*.parquet ──► 👁️ OPENROWSET views (gold.*) ──► 🧱 CETAS / External Tables ──► 🥇 gold container
```

---

## 🔐 Security & Access

| 🔑 Component | 🛡️ Access Method |
|:---|:---|
| 🏭 ADF ➜ ADLS | Linked Service |
| 🧱 Databricks ➜ ADLS | Unity Catalog **Storage Credential** (Access Connector Managed Identity) + **External Location** |
| 🔷 Synapse ➜ ADLS | **Managed Identity** + Database Scoped Credential |

> 🚫 No secrets or account keys hard-coded in notebooks or pipelines.

---

## 🎯 Key Learnings

- 🧠 Designing a **Medallion Architecture** (Bronze ➜ Silver ➜ Gold)
- 🔁 Building **dynamic, parameterized** ADF pipelines with Lookup + ForEach
- 🧱 Using **Unity Catalog** storage credentials & external locations
- ⚡ Transforming data at scale with **PySpark**
- 🔷 Serving data via **Synapse Serverless SQL** (OPENROWSET, External Tables)
- 🔐 Securing access with **Managed Identities**

---

## 🙏 Credits

🎥 Built by following the **[Azure End-To-End Data Engineering Project](https://www.youtube.com/watch?v=0GTZ-12hYtU)** tutorial on YouTube.

<div align="center">

### ⭐ If you found this project helpful, give it a star! ⭐

👨‍💻 Made with ❤️ by **[Raju Patel](https://github.com/rajupatel07)**

</div>
