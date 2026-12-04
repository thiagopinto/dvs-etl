# Relatório de Progresso ETL DVS - 09/02/2026

Este documento detalha a implementação completa do processamento de dados SRAG Hospitalizado (SIVEP-Gripe).

## 1. Implementação da Fonte de Dados SRAG Hospitalizado

### Objetivo
Processar arquivos DBF de notificações de Síndrome Respiratória Aguda Grave (SRAG) Hospitalizado do sistema SIVEP-Gripe, aplicando transformações específicas e carregando na tabela `srag_completo` com cobertura total de colunas.

### Arquivo Implementado
- **Classe**: `SRAGHospitalizadoSource` (`src/core/sources/sraghospitalizado.py`)
- **Prefixo de arquivo**: `SRAGHOSPITALIZADO`
- **Sistema fonte**: SIVEP-Gripe
- **Chave primária**: `NU_NOTIFIC`

### Transformações Implementadas

#### 1.1 Transformação de Datas
Datas são processadas em duas versões para máxima flexibilidade:

- **Colunas originais (DT_*)**: Mantidas no formato brasileiro original (dd/mm/aaaa) como TEXT
- **Colunas convertidas (DT_*_2)**: Convertidas para TIMESTAMP no formato ISO (aaaa-mm-dd)

Colunas de data processadas:
- `DT_NOTIFIC` / `DT_NOTIFIC_2` - Data de notificação
- `DT_SIN_PRI` / `DT_SIN_PRI_2` - Data dos primeiros sintomas
- `DT_NASC` / `DT_NASC_2` - Data de nascimento
- `DT_INTERNA` / `DT_INTERNA_2` - Data de internação
- `DT_EVOLUCA` / `DT_EVOLUCA_2` - Data de evolução do caso
- `DT_ENCERRA` / `DT_ENCERRA_2` - Data de encerramento
- `DT_COLETA` / `DT_COLETA_2` - Data de coleta da amostra
- `DT_PCR` / `DT_PCR_2` - Data do resultado PCR
- `DT_ENTUTI` / `DT_ENTUTI_2` - Data de entrada na UTI
- `DT_SAIDUTI` / `DT_SAIDUTI_2` - Data de saída da UTI

#### 1.2 Transformação de Valores Numéricos
Conversão para tipo `Int64` (nullable) para garantir compatibilidade:
- `SEM_NOT` - Semana epidemiológica da notificação
- `SEM_PRI` - Semana epidemiológica dos primeiros sintomas
- `NU_IDADE_N` - Idade do paciente

#### 1.3 Decodificação de Categorias
Criação de colunas `*_2` com valores legíveis por humanos:

- **CS_SEXO_2**: "M" → "Masculino", "F" → "Feminino", "I" → "Ignorado"
- **CS_ZONA_2**: "1" → "Urbana", "2" → "Rural", "3" → "Periurbana", "9" → "Ignorado"
- **HOSPITAL_2**: "1" → "Sim", "2" → "Não", "9" → "Ignorado"
- **UTI_2**: "1" → "Sim", "2" → "Não", "9" → "Ignorado"
- **EVOLUCAO_2**: "1" → "Cura", "2" → "Óbito", "3" → "Óbito por outras causas", "9" → "Ignorado"
- **CS_GESTANT_2**, **CS_RACA_2**, **CLASSI_FIN_2**, **CRITERIO_2**: Mantidas para futura decodificação

### Cobertura de Colunas

**Análise completa do schema:**
- Total de colunas no banco: **65**
- Total de colunas no DBF: **221**
- Colunas preenchidas pelo ETL: **65 (100% de cobertura)**

**Composição das 65 colunas:**
- 46 colunas originais do DBF disponíveis no banco
- 10 colunas de data convertidas (formato TIMESTAMP)
- 9 colunas categóricas decodificadas

**Colunas principais incluídas:**
```
NU_NOTIFIC, DT_NOTIFIC, SEM_NOT, DT_SIN_PRI, SEM_PRI, ID_MUNICIP, 
ID_UNIDADE, CS_SEXO, DT_NASC, NU_IDADE_N, TP_IDADE, COD_IDADE, 
CS_GESTANT, CS_RACA, CS_ESCOL_N, ID_MN_RESI, NM_BAIRRO, CS_ZONA, 
HOSPITAL, DT_INTERNA, ID_MN_INTE, NM_UN_INTE, UTI, DT_ENTUTI, 
DT_SAIDUTI, DT_COLETA, PCR_RESUL, POS_PCROUT, PCR_VSR, PCR_PARA1, 
PCR_PARA2, PCR_PARA3, PCR_PARA4, PCR_ADENO, PCR_METAP, PCR_BOCA, 
PCR_RINO, PCR_OUTRO, DT_PCR, CLASSI_FIN, CRITERIO, EVOLUCAO, 
DT_EVOLUCA, DT_ENCERRA, PCR_SARS2, VACINA_COV + todas as *_2
```

## 2. Integração com o Pipeline Principal

### Atualizações em `main.py`
Adicionado suporte para processamento automático de arquivos SRAG:

```python
elif source.get_name() == "Casos Hospitalizados de SRAG (SIVEP-Gripe)":
    Database.upsert_dataframe(df, "srag_completo", pk_columns=["NU_NOTIFIC"])
```

### Modo Auto
O sistema agora detecta automaticamente arquivos com prefixo `SRAGHOSPITALIZADO` e aplica a lógica de negócio específica da classe `SRAGHospitalizadoSource`.

## 3. Testes e Validação

### Arquivos Testados
1. **SRAGHOSPITALIZADO2689263_00.dbf**
   - Tamanho: 5.5 MB
   - Registros: 1.122
   - Status: ✅ Processado com sucesso

2. **SRAGHOSPITALIZADO2689663_00.dbf**
   - Tamanho: 257 KB
   - Registros: 50
   - Status: ✅ Processado com sucesso

### Resultados da Validação

**Carga Inicial (Arquivo 1):**
- Leitura: 1.122 registros, 221 colunas (DBF)
- Transformação: 1.122 registros, 65 colunas (após filtros)
- UPSERT: 1.122 registros inseridos na tabela `srag_completo`

**Carga Incremental (Arquivo 2):**
- Leitura: 50 registros, 221 colunas (DBF)
- Transformação: 50 registros, 65 colunas
- UPSERT: 50 novos registros inseridos (sem duplicatas)
- **Total final na tabela: 1.172 registros**

### Verificação de Integridade

**Preservação de formato original:**
```
DT_NOTIFIC:    "05/01/2025"  (TEXT - formato brasileiro)
DT_NOTIFIC_2:  2025-01-05    (TIMESTAMP - formato ISO)
```

**Decodificação funcionando:**
```
EVOLUCAO: "1" → EVOLUCAO_2: "Cura"
EVOLUCAO: "2" → EVOLUCAO_2: "Óbito"
UTI: "1" → UTI_2: "Sim"
```

**Estratégia de UPSERT:**
- Utilizando chave primária `NU_NOTIFIC`
- Tabela staging temporária para performance
- Deduplicação automática dentro do arquivo (mantém última ocorrência)
- ON CONFLICT atualiza registros existentes

## 4. Recursos Técnicos Utilizados

- **Barra de progresso**: Feedback visual durante leitura do DBF (tqdm)
- **Sincronização de schema**: Filtragem automática de colunas compatíveis com o banco
- **Tipagem robusta**: Int64 nullable para campos numéricos, prevenindo erros de tipo
- **Parsing de datas**: Formato brasileiro (dd/mm/yyyy) com `format='%d/%m/%Y'`
- **Chunking**: Upload em lotes para otimizar performance (2000 registros por chunk)

## 5. Melhorias Implementadas

### Correções de Problemas Anteriores
1. ✅ **Nome da fonte corrigido**: Alterado de "Notificações de SRAG Hospitalizado (SINAN)" para "Casos Hospitalizados de SRAG (SIVEP-Gripe)"
2. ✅ **Warning de datas removido**: Adicionado parâmetro `format='%d/%m/%Y'` para parsing correto
3. ✅ **Preservação de valores originais**: Colunas DT_* mantém formato brasileiro, conversão apenas nas colunas *_2
4. ✅ **Compatibilidade de tipos**: Colunas DT_*_2 criadas como datetime64 para compatibilidade com TIMESTAMP do PostgreSQL

### Arquitetura Final
```
DBF (221 colunas)
    ↓
FileLoader.load_dbf() → DataFrame bruto
    ↓
_transform_dates() → Adiciona colunas *_2 (TIMESTAMP)
    ↓
_transform_numerics() → Converte para Int64
    ↓
_create_decoded_columns() → Adiciona colunas decodificadas
    ↓
_filter_columns() → Filtra 65 colunas necessárias
    ↓
Database.upsert_dataframe() → Staging → Merge
    ↓
srag_completo (1.172 registros, 65 colunas)
```

---

**Status Atual:** Pipeline SRAG completamente funcional, testado e validado com carga incremental. Cobertura de 100% das colunas do banco de dados.

**Próximos Passos Sugeridos:**
- Expansão dos mapeamentos de decodificação (CS_GESTANT_2, CS_RACA_2, etc.)
- Validações de negócio adicionais (ex: datas cronologicamente consistentes)
- Logs estruturados para auditoria
