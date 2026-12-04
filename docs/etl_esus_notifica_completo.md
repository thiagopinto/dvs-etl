# ETL Process for `esus_notifica_completo`

## Objective
This document outlines the ETL (Extract, Transform, Load) process for populating the `esus_notifica_completo` table in the database.

## Source
The data source is the most recently modified CSV file located in the `data/input/esus_notif/` directory.

### Source File Characteristics
*   **Type:** CSV (Comma Separated Values)
*   **Delimiter:** Semicolon (`;`)
*   **Error Handling:** Bad lines in the CSV will be skipped during reading (`on_bad_lines='skip'`).

## Target
The target is the `esus_notifica_completo` table in the PostgreSQL database.

### Target Table Characteristics
*   **UPSERT Key:** The `Número da Notificação` column will be used as the primary key for UPSERT (Update or Insert) operations. This means if a record with the same `Número da Notificação` already exists, it will be updated; otherwise, a new record will be inserted.

## Column Mapping and Data Transformation Strategy

### General Approach
Only CSV columns with direct name matches to `TEXT` or `DOUBLE PRECISION` columns in the `esus_notifica_completo` table will be considered for loading in this initial iteration. Columns present in the CSV but not in the target table, or vice-versa, will be handled as follows:

*   **CSV columns not in DB:** Will be ignored.
*   **DB columns not in CSV (except `_2` dates):** Will be populated with `NULL` if not nullable, or ignored if they have default values or are auto-generated.
*   **`_2` Date Columns in DB:** Columns like `Data de Nascimento_2`, `Data da Notificação_2`, etc., which are of `TIMESTAMP` type in the database, will NOT be populated in this iteration without explicit conversion rules and source CSV column definitions. They are assumed to be derived or populated by another process.

### Specific Column Conversions

*   **`Número da Notificação`:**
    *   **Source Type (CSV):** `int64` (numeric)
    *   **Target Type (DB):** `TEXT`
    *   **Conversion:** Will be converted to `STRING` before loading.

*   **`CNES Notificação`:**
    *   **Source Type (CSV):** `float64` (numeric)
    *   **Target Type (DB):** `TEXT`
    *   **Conversion:** Will be converted to `STRING`. `NaN` (Not a Number) values from the CSV will be converted to empty strings or `None` as appropriate.

*   **Other common columns:**
    *   `Idade`, `Zona`: CSV `float64` to DB `DOUBLE PRECISION` (compatible).
    *   All other common columns (e.g., `Sexo`, `Bairro`, `Sintomas`, etc.): CSV `object` (string) to DB `TEXT` (compatible).

## ETL Process Steps
1.  Identify the latest CSV file in `data/input/esus_notif/`.
2.  Read the CSV file into a Pandas DataFrame using `sep=';'` and `on_bad_lines='skip'`.
3.  Select and rename DataFrame columns to match target `esus_notifica_completo` table column names.
4.  Apply necessary type conversions for `Número da Notificação` and `CNES Notificação`.
5.  Utilize the `Database.upsert_dataframe` method from `src/utils/database.py` to load the transformed data into the `esus_notifica_completo` table.

## Monitoring and Testing
A dedicated test script will be created to verify the successful execution of the ETL process and the integrity of the loaded data.
