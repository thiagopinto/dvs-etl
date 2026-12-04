import pandas as pd
from src.interfaces.source import IDataSource
from src.utils.loaders import FileLoader

class SRAGHospitalizadoSource(IDataSource):
    def get_name(self) -> str:
        return "Casos Hospitalizados de SRAG (SIVEP-Gripe)"

    def _transform_dates(self, df: pd.DataFrame) -> pd.DataFrame:
        date_cols = [
            "DT_NOTIFIC", "DT_SIN_PRI", "DT_NASC", "DT_INTERNA", "DT_EVOLUCA", 
            "DT_ENCERRA", "DT_COLETA", "DT_PCR", "DT_ENTUTI", "DT_SAIDUTI"
        ]
        
        for col in date_cols:
            if col in df.columns:
                # Create _2 suffixed columns with converted datetime (TIMESTAMP for database)
                df[f"{col}_2"] = pd.to_datetime(df[col], format='%d/%m/%Y', errors='coerce')
                # Keep original column as-is (TEXT format from DBF)
        return df

    def _transform_numerics(self, df: pd.DataFrame) -> pd.DataFrame:
        numeric_cols = [
            "SEM_NOT", "SEM_PRI", "NU_IDADE_N"
        ]
        
        for col in numeric_cols:
            if col in df.columns:
                # Convert to numeric, coercing errors to NaN, then to nullable Int64
                df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')
        return df
    
    def _create_decoded_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Cria colunas *_2 com valores decodificados para categorias específicas"""
        # Mapeamentos simplificados - podem ser expandidos conforme necessário
        
        if 'CS_SEXO' in df.columns:
            df['CS_SEXO_2'] = df['CS_SEXO'].map({'M': 'Masculino', 'F': 'Feminino', 'I': 'Ignorado'})
        
        if 'CS_GESTANT' in df.columns:
            df['CS_GESTANT_2'] = df['CS_GESTANT']
        
        if 'CS_RACA' in df.columns:
            df['CS_RACA_2'] = df['CS_RACA']
            
        if 'CS_ZONA' in df.columns:
            df['CS_ZONA_2'] = df['CS_ZONA'].map({'1': 'Urbana', '2': 'Rural', '3': 'Periurbana', '9': 'Ignorado'})
        
        if 'HOSPITAL' in df.columns:
            df['HOSPITAL_2'] = df['HOSPITAL'].map({'1': 'Sim', '2': 'Não', '9': 'Ignorado'})
        
        if 'UTI' in df.columns:
            df['UTI_2'] = df['UTI'].map({'1': 'Sim', '2': 'Não', '9': 'Ignorado'})
        
        if 'CLASSI_FIN' in df.columns:
            df['CLASSI_FIN_2'] = df['CLASSI_FIN'].map({
                '1': 'SRAG por influenza',
                '2': 'SRAG por outro vírus respiratório',
                '3': 'SRAG por outro agente etiológico',
                '4': 'SRAG não especificado',
                '5': 'SRAG por covid-19'
            })
        
        if 'CRITERIO' in df.columns:
            df['CRITERIO_2'] = df['CRITERIO'].map({
                '1': 'Laboratorial',
                '2': 'Clínico Epidemiológico',
                '3': 'Clínico',
                '4': 'Clínico Imagem'
            })
        
        if 'EVOLUCAO' in df.columns:
            df['EVOLUCAO_2'] = df['EVOLUCAO'].map({'1': 'Cura', '2': 'Óbito', '3': 'Óbito por outras causas', '9': 'Ignorado'})
        
        return df

    COLUMNS_TO_KEEP = [
        # Chave primária
        "NU_NOTIFIC",
        # Colunas originais disponíveis no banco
        "DT_NOTIFIC", "SEM_NOT", "DT_SIN_PRI", "SEM_PRI", "ID_MUNICIP", 
        "ID_UNIDADE", "CS_SEXO", "DT_NASC", "NU_IDADE_N", "TP_IDADE", 
        "COD_IDADE", "CS_GESTANT", "CS_RACA", "CS_ESCOL_N", "ID_MN_RESI", 
        "NM_BAIRRO", "CS_ZONA", "HOSPITAL", "DT_INTERNA", "ID_MN_INTE", 
        "NM_UN_INTE", "UTI", "DT_ENTUTI", "DT_SAIDUTI", "DT_COLETA", 
        "PCR_RESUL", "POS_PCROUT", "PCR_VSR", "PCR_PARA1", "PCR_PARA2", 
        "PCR_PARA3", "PCR_PARA4", "PCR_ADENO", "PCR_METAP", "PCR_BOCA", 
        "PCR_RINO", "PCR_OUTRO", "DT_PCR", "CLASSI_FIN", "CRITERIO", 
        "EVOLUCAO", "DT_EVOLUCA", "DT_ENCERRA", "PCR_SARS2", "VACINA_COV",
        # Colunas transformadas _2 (criadas pela transformação)
        "DT_NOTIFIC_2", "DT_SIN_PRI_2", "DT_NASC_2", "DT_INTERNA_2", 
        "DT_ENTUTI_2", "DT_SAIDUTI_2", "DT_COLETA_2", "DT_PCR_2", 
        "DT_EVOLUCA_2", "DT_ENCERRA_2", "CS_SEXO_2", "CS_GESTANT_2", 
        "CS_RACA_2", "CS_ZONA_2", "HOSPITAL_2", "UTI_2", "CLASSI_FIN_2", 
        "CRITERIO_2", "EVOLUCAO_2"
    ]

    def _filter_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        # Mantém apenas as colunas que existem no DF e estão na nossa lista de interesse
        available_cols = [c for c in self.COLUMNS_TO_KEEP if c in df.columns]
        return df[available_cols].copy()

    def read(self, file_path: str) -> pd.DataFrame:
        if not file_path.lower().endswith('.dbf'):
             raise ValueError("Fonte de SRAG Hospitalizado requer arquivo .dbf")

        print(f" -> [SRAGHospitalizadoSource] Carregando DBF: {file_path}")
        df = FileLoader.load_dbf(file_path)
        
        # Aplicar transformações de data (cria colunas *_2)
        df = self._transform_dates(df)

        # Aplicar transformações numéricas
        df = self._transform_numerics(df)
        
        # Criar colunas decodificadas
        df = self._create_decoded_columns(df)
        
        # Filtrar apenas colunas necessárias
        df = self._filter_columns(df)
        
        # Deduplicar registros para evitar erro no UPSERT
        # Mantemos a última ocorrência (presumindo ser a mais atualizada no arquivo)
        # Assumindo que NU_NOTIFIC é a chave primária principal para SRAG,
        # mas pode precisar de ajuste dependendo do schema exato da tabela 'srag_completo'
        pk_cols = ["NU_NOTIFIC"] 
        if all(col in df.columns for col in pk_cols):
            original_len = len(df)
            df.drop_duplicates(subset=pk_cols, keep='last', inplace=True)
            if len(df) < original_len:
                print(f" -> [Aviso] {original_len - len(df)} registros duplicados removidos (mantido o último).")
        
        return df