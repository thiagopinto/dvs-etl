import unittest
import pandas as pd
import os
from sqlalchemy import text
from src.utils.database import Database
from src.core.sources.esus_notifica_completo import EsusNotificaCompletoETL
from main import run_auto_mode # Assuming main.py can be called to trigger auto mode

class TestEsusNotificaCompletoETL(unittest.TestCase):
    test_csv_dir = "data/input/esus_notif"
    test_csv_file = os.path.join(test_csv_dir, "test_esus_notifica_completo.csv")
    db_table = "esus_notifica_completo"
    
    @classmethod
    def setUpClass(cls):
        # Ensure the test directory exists
        os.makedirs(cls.test_csv_dir, exist_ok=True)
        
        # Create a dummy CSV file for testing
        test_data = {
            "Número da Notificação": [1, 2, 3],
            "Município da Notificação": ["MunicipioA", "MunicipioB", "MunicipioC"],
            "Sexo": ["M", "F", "M"],
            "Município de Residência": ["ResidenciaA", "ResidenciaB", "ResidenciaC"],
            "Data de Nascimento": ["01/01/1990", "02/02/1985", "03/03/2000"],
            "Bairro": ["Bairro1", "Bairro2", "Bairro3"],
            "Raça/Cor": ["Branca", "Preta", "Parda"],
            "Idade": [30.0, 35.0, 20.0],
            "Zona": [1.0, 2.0, 1.0],
            "Sintomas": ["Febre", "Tosse", "Dor de Cabeça"],
            "Data da Notificação": ["10/01/2023", "11/01/2023", "12/01/2023"],
            "Data do início dos sintomas": ["05/01/2023", "06/01/2023", "07/01/2023"],
            "Tipo de Teste Outros 1": ["PCR", "Antigeno", "PCR"],
            "Data da Coleta Outros 1": ["08/01/2023", "09/01/2023", "10/01/2023"],
            "Resultado Outros 1": ["Positivo", "Negativo", "Positivo"],
            "Evolução Caso": ["Cura", "Cura", "Cura"],
            "Classificação Final": ["Confirmado", "Descartado", "Confirmado"],
            "Data de encerramento": ["15/01/2023", "16/01/2023", "17/01/2023"],
            "CNES Notificação": [1234567.0, 7654321.0, None], # Testing None/NaN handling
            # Add extra columns not in DB to ensure they are ignored
            "Extra Column 1": ["A", "B", "C"],
            "Extra Column 2": ["D", "E", "F"]
        }
        cls.test_df = pd.DataFrame(test_data)
        cls.test_df.to_csv(cls.test_csv_file, sep=';', index=False)
        
        # Ensure database table is clean before running tests
        engine = Database.get_engine()
        with engine.connect() as conn:
            conn.execute(text(f'DELETE FROM {cls.db_table} WHERE "Número da Notificação" IN (\'1\', \'2\', \'3\')'))
            conn.commit()

    @classmethod
    def tearDownClass(cls):
        # Clean up: remove the dummy CSV file
        os.remove(cls.test_csv_file)
        
        # Clean up: remove test data from the database
        engine = Database.get_engine()
        with engine.connect() as conn:
            conn.execute(text(f'DELETE FROM {cls.db_table} WHERE "Número da Notificação" IN (\'1\', \'2\', \'3\')'))
            conn.commit()

    def test_etl_process_and_data_load(self):
        # 1. Run the ETL process using run_auto_mode (which will trigger EsusNotificaCompletoSource)
        # We need to ensure that the main.py is set up to call our EsusNotificaCompletoSource
        # For a direct test without relying on main's auto-discovery, we can call ETL directly:
        etl = EsusNotificaCompletoETL(csv_dir=self.test_csv_dir, db_table=self.db_table)
        success = etl.run_etl()
        self.assertTrue(success, "ETL process should run successfully.")

        # 2. Verify data in the database
        engine = Database.get_engine()
        with engine.connect() as conn:
            query = f'SELECT * FROM {self.db_table} WHERE "Número da Notificação" IN (\'1\', \'2\', \'3\') ORDER BY "Número da Notificação"'
            db_df = pd.read_sql(text(query), conn)

        self.assertFalse(db_df.empty, "DataFrame fetched from DB should not be empty.")
        self.assertEqual(len(db_df), 3, "Should have 3 records loaded.")

        # Basic verification of some columns
        self.assertEqual(db_df.iloc[0]["Número da Notificação"], "1")
        self.assertEqual(db_df.iloc[1]["Sexo"], "F")
        self.assertEqual(db_df.iloc[2]["Idade"], 20.0)
        
        # Test CNES Notificação None handling
        self.assertIsNone(db_df.iloc[2]["CNES Notificação"])
        self.assertEqual(db_df.iloc[0]["CNES Notificação"], "1234567")
        

if __name__ == "__main__":
    unittest.main()
