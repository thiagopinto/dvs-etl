from src.interfaces.source import IDataSource
from src.core.sources.esus_notifica_completo import EsusNotificaCompletoETL
import pandas as pd

class EsusNotificaCompletoSource(IDataSource):
    def get_name(self) -> str:
        return "ESUS Notificações Completas (ETL)"

    def read(self, file_path: str) -> pd.DataFrame:
        """
        Inicia o processo ETL para ESUS Notificações Completas.
        O file_path é ignorado neste caso, pois o ETL busca o arquivo mais recente.
        """
        print(f"Iniciando ETL para ESUS Notificações Completas (ignoring file_path: {file_path})...")
        etl = EsusNotificaCompletoETL()
        success = etl.run_etl()
        
        if success:
            print("ETL de ESUS Notificações Completas concluído com sucesso.")
        else:
            print("ETL de ESUS Notificações Completas falhou.")
        
        # Retorna um DataFrame vazio pois a carga é direta no banco de dados.
        return pd.DataFrame()
