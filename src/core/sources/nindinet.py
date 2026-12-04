import pandas as pd
from src.interfaces.source import IDataSource
from src.utils.loaders import FileLoader

class NindinetSource(IDataSource):
    def get_name(self) -> str:
        return "Notificações de NINDINET (SINAN)"

    def _transform_dates(self, df: pd.DataFrame) -> pd.DataFrame:
        date_cols = [
            "DT_NOTIFIC", "DT_SIN_PRI", "DT_NASC", "DT_INVEST",
            "DT_OBITO", "DT_ENCERRA", "DT_DIGITA", "DT_TRANSUS", "DT_TRANSDM",  
            "DT_TRANSSM", "DT_TRANSRM", "DT_TRANSRS", "DT_TRANSSE"
        ]
        
        for col in date_cols:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors='coerce')
        return df

    def _transform_numerics(self, df: pd.DataFrame) -> pd.DataFrame:
        # Based on the columns I've seen, here's a guess of numeric columns.
        # This might need adjustment.
        numeric_cols = [
            "SEM_NOT", "SEM_PRI", "NU_ANO", "CS_SEXO", "CS_GESTANT", "CS_RACA", "CS_ESCOL_N", "CS_ZONA",
            "NDUPLIC_N", "IN_VINCULA", "CLASSI_FIN", "CRITERIO", "TPAUTOCTO", "COUFINF", "COPAISINF", 
            "COMUNINF", "CODISINF", "CO_BAINFC", "EVOLUCAO", "CS_FLXRET", "FLXRECEBI", "IDENT_MICR", "MIGRADO_W"
        ]
        
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')
        return df

    def _calculate_age_ranges(self, idade_anos):
        if pd.isna(idade_anos):
            return None, None
            
        idade = int(idade_anos)
        
        if idade < 1: return "[<1]", 0
        elif 1 <= idade <= 4: return "[1, 4]", 1
        elif 5 <= idade <= 9: return "[5, 9]", 2
        elif 10 <= idade <= 14: return "[10, 14]", 3
        elif 15 <= idade <= 19: return "[15, 19]", 4
        elif 20 <= idade <= 29: return "[20, 29]", 5
        elif 30 <= idade <= 39: return "[30, 39]", 6
        elif 40 <= idade <= 49: return "[40, 49]", 7
        elif 50 <= idade <= 59: return "[50, 59]", 8
        elif 60 <= idade <= 69: return "[60, 69]", 9
        elif 70 <= idade <= 79: return "[70, 79]", 10
        elif idade >= 80: return "[80, >]", 11
            
        return None, None

    def _transform_age(self, df: pd.DataFrame) -> pd.DataFrame:
        if "NU_IDADE_N" not in df.columns:
            return df

        nu_idade_n = pd.to_numeric(df["NU_IDADE_N"], errors='coerce')
        df["TIPO_IDADE"] = (nu_idade_n // 1000)
        valor_idade = (nu_idade_n % 1000)
        
        df["IDADE_2"] = pd.NA
        mask_anos = df["TIPO_IDADE"] == 4
        mask_menor = df["TIPO_IDADE"].isin([1, 2, 3])
        
        df.loc[mask_anos, "IDADE_2"] = valor_idade
        df.loc[mask_menor, "IDADE_2"] = 0
        
        df["IDADE_2"] = df["IDADE_2"].astype(float)
        
        faixas = []
        codigos = []
        
        for idade in df["IDADE_2"]:
            faixa, cod = self._calculate_age_ranges(idade)
            faixas.append(faixa)
            codigos.append(cod)
            
        df["FAIXA_ETARIA"] = faixas
        df["COD_FAIXA_ETARIA"] = codigos
        
        df["COD_FAIXA_ETARIA"] = pd.to_numeric(df["COD_FAIXA_ETARIA"], errors='coerce').astype('Int64')

        return df

    # For now, keeping all columns as we don't know which ones to drop.
    COLUMNS_TO_KEEP = [
        'NU_NOTIFIC', 'TP_NOT', 'ID_AGRAVO', 'CS_SUSPEIT', 'IN_AIDS', 'CS_MENING', 'DT_NOTIFIC', 'SEM_NOT', 'NU_ANO', 
        'SG_UF_NOT', 'ID_MUNICIP', 'ID_REGIONA', 'ID_UNIDADE', 'DT_SIN_PRI', 'SEM_PRI', 'NM_PACIENT', 'DT_NASC', 
        'FONETICA_N', 'SOUNDEX', 'NU_IDADE_N', 'CS_SEXO', 'CS_GESTANT', 'CS_RACA', 'CS_ESCOL_N', 'ID_CNS_SUS', 
        'NM_MAE_PAC', 'SG_UF', 'ID_MN_RESI', 'ID_RG_RESI', 'ID_DISTRIT', 'ID_BAIRRO', 'NM_BAIRRO', 'ID_LOGRADO', 
        'NM_LOGRADO', 'NU_NUMERO', 'NM_COMPLEM', 'ID_GEO1', 'ID_GEO2', 'NM_REFEREN', 'NU_CEP', 'NU_DDD_TEL', 'NU_TELEFON', 
        'CS_ZONA', 'ID_PAIS', 'NDUPLIC_N', 'IN_VINCULA', 'DT_INVEST', 'ID_OCUPA_N', 'CLASSI_FIN', 'CRITERIO', 
        'TPAUTOCTO', 'COUFINF', 'COPAISINF', 'COMUNINF', 'CODISINF', 'CO_BAINFC', 'NOBAIINF', 'DOENCA_TRA', 
        'EVOLUCAO', 'DT_OBITO', 'DT_ENCERRA', 'DT_DIGITA', 'DT_TRANSUS', 'DT_TRANSDM', 'DT_TRANSSM', 'DT_TRANSRM', 
        'DT_TRANSRS', 'DT_TRANSSE', 'NU_LOTE_V', 'NU_LOTE_H', 'CS_FLXRET', 'FLXRECEBI', 'IDENT_MICR', 'MIGRADO_W', 
        'CO_USUCAD', 'CO_USUALT', 'TP_SISTEMA', 'TPUNINOT',
        # Added columns
        "IDADE_2", "TIPO_IDADE", "FAIXA_ETARIA", "COD_FAIXA_ETARIA"
    ]

    def _filter_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        available_cols = [c for c in self.COLUMNS_TO_KEEP if c in df.columns]
        return df[available_cols].copy()

    def read(self, file_path: str) -> pd.DataFrame:
        if not file_path.lower().endswith('.dbf'):
             raise ValueError("Fonte de NINDINET requer arquivo .dbf")

        print(f" -> [NindinetSource] Carregando DBF: {file_path}")
        df = FileLoader.load_dbf(file_path)
        
        df = self._transform_dates(df)
        df = self._transform_numerics(df)
        df = self._transform_age(df)
        df = self._filter_columns(df)
        
        pk_cols = ["ID_AGRAVO", "NU_NOTIFIC", "NU_ANO"]
        if all(col in df.columns for col in pk_cols):
            original_len = len(df)
            df.drop_duplicates(subset=pk_cols, keep='last', inplace=True)
            if len(df) < original_len:
                print(f" -> [Aviso] {original_len - len(df)} registros duplicados removidos (mantido o último).")
        
        return df
