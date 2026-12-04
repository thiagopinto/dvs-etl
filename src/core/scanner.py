import os
import glob
from typing import Optional
from src.interfaces.scanner import IFileScanner

class FileScanner(IFileScanner):
    """
    Implementação concreta do Scanner de sistema de arquivos local.
    """
    
    def __init__(self, directory: str):
        self.directory = directory

    def get_latest_file(self, prefix: str, extension: str = ".dbf") -> Optional[str]:
        # Modificado para ser case-insensitive na extensão
        pattern_lower = os.path.join(self.directory, f"{prefix}*{extension.lower()}")
        pattern_upper = os.path.join(self.directory, f"{prefix}*{extension.upper()}")
        
        files = glob.glob(pattern_lower) + glob.glob(pattern_upper)
        
        # Remove duplicatas se um arquivo corresponder a ambos os padrões (improvável, mas seguro)
        files = list(set(files))
        
        if not files:
            return None
        
        # Critério de ordenação robusto para arquivos SINAN:
        # 1. Numeração presente no nome do arquivo (prioridade)
        # 2. Data de modificação (critério de desempate)
        def get_sort_key(f):
            filename = os.path.basename(f)
            # Extrai apenas os dígitos para comparação numérica
            digits = "".join([c for c in filename if c.isdigit()])
            num_val = int(digits) if digits else 0
            return (num_val, os.path.getmtime(f))

        return max(files, key=get_sort_key)
