from src.core.sources.dengue import DengueSource
from src.core.sources.chikungunya import ChikungunyaSource
from src.core.sources.nindinet import NindinetSource
from src.core.sources.sraghospitalizado import SRAGHospitalizadoSource
from src.core.sources.esus_notifica_completo_source import EsusNotificaCompletoSource
from src.interfaces.source import IDataSource

class SourceFactory:
    """
    Fabrica a instância correta da fonte de dados baseada no prefixo ou identificador.
    """
    
    @staticmethod
    def get_source_by_prefix(prefix: str) -> IDataSource:
        if prefix == 'DENGON':
            return DengueSource()
        elif prefix == 'CHIKON':
            return ChikungunyaSource()
        elif prefix == 'NINDIN':
            return NindinetSource()
        elif prefix == 'SRAGHOSPITALIZADO':
            return SRAGHospitalizadoSource()
        elif prefix == 'ESUSNOTIF':
            return EsusNotificaCompletoSource()
        else:
            raise ValueError(f"Não há implementação de fonte para o prefixo: {prefix}")
