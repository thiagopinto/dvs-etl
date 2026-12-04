import pandas as pd
import os
from datetime import datetime
from src.utils.database import Database

class EsusNotificaCompletoETL:
    def __init__(self, csv_dir="data/input/esus_notif", db_table="esus_notifica_completo"):
        self.csv_dir = csv_dir
        self.db_table = db_table
        self.db_engine = Database.get_engine()
        
        # Define column mapping from CSV to DB
        # Only includes columns that exist in the DB and are meant to be populated from CSV
        # Excluding _2 date columns for now as per strategy
        self.column_mapping = {
            "Número da Notificação": "Número da Notificação",
            "Município da Notificação": "Município da Notificação",
            "Sexo": "Sexo",
            "Município de Residência": "Município de Residência",
            "Data de Nascimento": "Data de Nascimento", # Both for direct and _2 derivation
            "Bairro": "Bairro",
            "Raça/Cor": "Raça/Cor",
            "Idade": "Idade",
            "Zona": "Zona",
            "Sintomas": "Sintomas",
            "Data da Notificação": "Data da Notificação", # Both for direct and _2 derivation
            "Data do início dos sintomas": "Data do início dos sintomas", # Both for direct and _2 derivation
            "Tipo de Teste Outros 1": "Tipo de Teste Outros 1",
            "Data da Coleta Outros 1": "Data da Coleta Outros 1", # Both for direct and _2 derivation
            "Resultado Outros 1": "Resultado Outros 1",
            "Evolução Caso": "Evolução Caso",
            "Classificação Final": "Classificação Final",
            "Data de encerramento": "Data de encerramento", # Both for direct and _2 derivation
            "CNES Notificação": "CNES Notificação"
        }

    def find_latest_csv(self):
        latest_file = None
        latest_mtime = 0

        try:
            for f_name in os.listdir(self.csv_dir):
                if f_name.endswith(".csv"):
                    f_path = os.path.join(self.csv_dir, f_name)
                    f_mtime = os.path.getmtime(f_path)
                    if f_mtime > latest_mtime:
                        latest_mtime = f_mtime
                        latest_file = f_path
        except FileNotFoundError:
            print(f"Diretório '{self.csv_dir}' não encontrado.")
            return None
        
        if not latest_file:
            print(f"Nenhum arquivo CSV encontrado em '{self.csv_dir}'.")
        return latest_file

    def extract(self, csv_file_path):
        print(f"Extraindo dados de: {csv_file_path}")
        try:
            # Using semicolon as separator and skipping bad lines
            df = pd.read_csv(csv_file_path, sep=';', on_bad_lines='skip')
            # Filter DataFrame to only include columns we care about
            df = df[self.column_mapping.keys()]
            return df
        except Exception as e:
            print(f"Erro ao extrair dados do CSV: {e}")
            return pd.DataFrame()

    def transform(self, df):
        if df.empty:
            print("DataFrame vazio para transformação.")
            return pd.DataFrame()

        print("Iniciando transformação de dados...")
        
        # Rename columns to match DB for non-_2 columns
        # Create a new mapping dict to avoid modifying self.column_mapping directly
        direct_column_mapping = {k: v for k, v in self.column_mapping.items() if not v.endswith('_2')}
        df.rename(columns=direct_column_mapping, inplace=True)

        # Type conversions
        # Número da Notificação: int64 (CSV) -> TEXT (DB)
        if "Número da Notificação" in df.columns:
            df["Número da Notificação"] = df["Número da Notificação"].astype(str)
        
        # CNES Notificação: float64 (CSV) -> TEXT (DB)
        # Convert NaN to None before converting to string, so it becomes NULL in DB
        if "CNES Notificação" in df.columns:
            df["CNES Notificação"] = df["CNES Notificação"].apply(
                lambda x: str(int(x)) if pd.notna(x) else None
            )

        # Date conversions for _2 columns (from TEXT to TIMESTAMP)
        date_cols_to_convert = {
            "Data de Nascimento": "Data de Nascimento_2",
            "Data da Notificação": "Data da Notificação_2",
            "Data do início dos sintomas": "Data do início dos sintomas_2",
            "Data da Coleta Outros 1": "Data da Coleta Outros 1_2",
            "Data de encerramento": "Data de encerramento_2"
        }
        
        for csv_col, db_col_2 in date_cols_to_convert.items():
            # Check if the CSV column actually exists in the DataFrame before conversion
            if csv_col in df.columns:
                # Convert to datetime, coercing errors to NaT (Not a Time)
                df[db_col_2] = pd.to_datetime(df[csv_col], format="%d/%m/%Y", errors='coerce')
                # Replace NaT with None for database compatibility (SQL NULL)
                df[db_col_2] = df[db_col_2].where(pd.notna(df[db_col_2]), None)

        print("Transformação de dados concluída.")
        return df

    def load(self, df):
        if df.empty:
            print("DataFrame vazio para carregamento.")
            return

        print(f"Carregando dados para a tabela '{self.db_table}'...")
        try:
            # Using upsert_dataframe from src.utils.database
            Database.upsert_dataframe(
                df=df,
                table_name=self.db_table,
                pk_columns=["Número da Notificação"]
            )
            print("Carregamento de dados concluído com sucesso.")
        except Exception as e:
            print(f"Erro ao carregar dados: {e}")

    def run_etl(self):
        print("Iniciando processo ETL para esus_notifica_completo...")
        csv_file = self.find_latest_csv()
        if not csv_file:
            print("ETL abortado: Nenhum arquivo CSV recente encontrado.")
            return False
        
        df = self.extract(csv_file)
        if df.empty:
            print("ETL abortado: Dados não extraídos ou vazios.")
            return False
        
        df_transformed = self.transform(df)
        if df_transformed.empty:
            print("ETL abortado: Dados transformados vazios.")
            return False
            
        self.load(df_transformed)
        print("Processo ETL para esus_notifica_completo concluído.")
        return True

if __name__ == "__main__":
    etl = EsusNotificaCompletoETL()
    etl.run_etl()
