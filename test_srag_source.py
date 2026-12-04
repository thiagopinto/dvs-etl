import pandas as pd
from src.core.sources.sraghospitalizado import SRAGHospitalizadoSource
from src.utils.loaders import FileLoader
import os

# Set the path to the DBF file
file_path = "data/input/SRAGHOSPITALIZADO2689263_00.dbf"

if __name__ == "__main__":
    if not os.path.exists(file_path):
        print(f"Error: File not found at {file_path}")
    else:
        source = SRAGHospitalizadoSource()
        try:
            df = source.read(file_path)
            print(f"\nSuccessfully read and transformed {len(df)} records from {file_path}")
            
            print("\nColumns in processed DataFrame (after SRAGHospitalizadoSource):")
            for col in df.columns:
                print(f"- '{col}'") # Print with quotes to show any whitespace or hidden chars

            print("\n--- Inspecting ID_MUNICIP in processed DataFrame ---")
            if 'ID_MUNICIP' in df.columns:
                print("\n'ID_MUNICIP' column confirmed in processed DataFrame.")
                print("ID_MUNICIP head:")
                print(df['ID_MUNICIP'].head().to_markdown())
                print(f"\nID_MUNICIP null count: {df['ID_MUNICIP'].isnull().sum()}")
                print(f"ID_MUNICIP dtype: {df['ID_MUNICIP'].dtype}")
            else:
                print("ERROR: 'ID_MUNICIP' column NOT found in the processed DataFrame.")

            print("\n--- Inspecting CLASSI_FIN and CLASSI_FIN_2 ---")
            if 'CLASSI_FIN' in df.columns and 'CLASSI_FIN_2' in df.columns:
                print("\nValue counts for CLASSI_FIN (Original):")
                print(df['CLASSI_FIN'].value_counts(dropna=False).to_markdown())
                print("\nValue counts for CLASSI_FIN_2 (Mapped):")
                print(df['CLASSI_FIN_2'].value_counts(dropna=False).to_markdown())
            else:
                print("CLASSI_FIN or CLASSI_FIN_2 missing.")

            print("\n--- Inspecting CRITERIO and CRITERIO_2 ---")
            if 'CRITERIO' in df.columns and 'CRITERIO_2' in df.columns:
                print("\nValue counts for CRITERIO (Original):")
                print(df['CRITERIO'].value_counts(dropna=False).to_markdown())
                print("\nValue counts for CRITERIO_2 (Mapped):")
                print(df['CRITERIO_2'].value_counts(dropna=False).to_markdown())
            else:
                print("CRITERIO or CRITERIO_2 missing.")

        except Exception as e:
            print(f"Error processing file: {e}")
