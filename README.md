# IBM Toll Data ETL Pipeline

## Project Overview

This project implements an ETL (Extract, Transform, Load) pipeline using **Apache Airflow and Docker**.

The main objective is to extract toll data from multiple file formats, transform and combine the extracted data, and load the final dataset into a CSV file.

Apache Airflow is used to orchestrate and manage the ETL workflow, while Docker provides a containerized environment to run the application.

## Technologies Used

- **Apache Airflow 3.1.7:** Workflow orchestration and DAG management.
- **Docker:** Containerization and environment management.
- **Docker Compose:** Container configuration and deployment.
- **Bash:** Data extraction and file processing.
- **CSV, TSV, Fixed-width files:** Input data formats.

## ETL Workflow

The pipeline consists of three main stages:

### 1. Extract

Extract data from three different file formats:

- CSV: Vehicle data.
- TSV: Toll plaza data.
- Fixed-width: Payment data.

The extraction process uses Bash commands to retrieve the required columns and fields from each source file.

### 2. Transform

- Combine the extracted datasets.
- Organize the data into a unified structure.
- Generate a transformed CSV file.

### 3. Load

Load the final transformed dataset into the output directory as `toll_data.csv`.

## Workflow Orchestration

Apache Airflow manages the ETL process through a Directed Acyclic Graph (DAG).

The workflow includes the following tasks:

1. `unzip_data`: Extract the source archive.
2. `extract_data_from_csv`: Extract vehicle data.
3. `extract_data_from_tsv`: Extract toll plaza data.
4. `extract_data_from_fixed_width`: Extract payment data.
5. `transform_data`: Combine the extracted data.
6. `load_data`: Load the final dataset.

## Project Structure

```text
etl_project/
│
├── dags/
│   └── finalassignment/
│       ├── ETL_toll_data.py
│       └── staging/
│
├── data/
├── logs/
├── plugins/
├── docker-compose.yaml
└── README.md
```

## Prerequisites

Before running the project, make sure you have:

- Docker Desktop installed.
- Docker Compose available.
- Git installed.

## Installation and Execution

### 1. Clone the Repository

```bash
[git clone YOUR_GITHUB_REPOSITORY_URL](https://github.com/Abdullah-Masoud-AM/IBM-Toll-Data-ETL.git)
```

### 2. Navigate to the Project Directory

```bash
cd IBM-Toll-Data-ETL
```

### 3. Start the Containers

```bash
docker compose up -d
```

### 4. Access Apache Airflow

Open your browser and navigate to:

```text
http://localhost:8080
```

Log in using your Airflow credentials.

### 5. Run the DAG

- Find the `ETL_toll_data` DAG.
- Enable or trigger the DAG.
- Monitor the execution through the Airflow Graph or Grid view.

## Output

After successful execution, the pipeline generates:

- `transformed_data.csv`
- `toll_data.csv`

The final output is stored in the project's data directory.

## Docker Hub

The project Docker image is available on Docker Hub:

([https://hub.docker.com/u/abdullah0155](https://hub.docker.com/repository/docker/abdullah0155/ibm-toll-etl/general))

Pull the image using:

```bash
docker pull abdullah0155/ibm-toll-etl:1.0
```

## Learning Outcomes

Through this project, I gained practical experience in:

- Building ETL pipelines.
- Working with different data file formats.
- Using Bash commands for data processing.
- Creating and managing Apache Airflow DAGs.
- Orchestrating ETL workflows.
- Containerizing applications using Docker.
- Managing project environments using Docker Compose.

## Author

**Abdullah Masoud**

Docker Hub:([https://hub.docker.com/u/abdullah0155](https://hub.docker.com/repository/docker/abdullah0155/ibm-toll-etl/general))

---

*This project was developed as part of my journey in learning Data Engineering and building practical ETL solutions.*
