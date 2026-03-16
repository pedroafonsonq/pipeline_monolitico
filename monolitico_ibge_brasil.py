import requests
import pandas as pd
import pandas_gbq
from google.oauth2 import service_account

def executar_pipeline_monolitico():

    # 1. EXTRACT (EXTRAÇÃO)

    print("-> Iniciando a fase de Extração (Extract)...")
    url = "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"
    resposta = requests.get(url)
    dados_brutos = resposta.json()

    # 2. TRANSFORM (TRANSFORMAÇÃO)

    print("-> Iniciando a fase de Transformação (Transform) na memória local...")
    lista_cidades = []

    # Transformação A: Limpeza e Tratamento de Exceções
    for municipio in dados_brutos:
        try:
            sigla = municipio['microrregiao']['mesorregiao']['UF']['sigla']
        except (TypeError, KeyError):
            sigla = None

        lista_cidades.append({
            'id_municipio': str(municipio.get('id')),
            'sigla_estado': sigla
        })

    df = pd.DataFrame(lista_cidades)

    # Transformação B: Testes de Qualidade acoplados no meio do código
    if df['id_municipio'].isnull().any():
        raise ValueError("CRASH: Existem IDs nulos! A execução parou.")
    if df['id_municipio'].duplicated().any():
        raise ValueError("CRASH: Existem IDs duplicados! A execução parou.")

    # Transformação C: Tratamento de dados nulos (Warning simulado)
    qtd_nulos = df['sigla_estado'].isnull().sum()
    if qtd_nulos > 0:
        df['sigla_estado'] = df['sigla_estado'].fillna('Desconhecido')

    # Transformação D: Regra de Negócio (Matemática no Pandas)
    # Em vez de usar o banco de dados, o computador local assume o processamento.
    df_agrupado = df.groupby('sigla_estado').size().reset_index(name='total_cidades')
    df_agrupado = df_agrupado.sort_values(by='total_cidades', ascending=False)


    # 3. LOAD (CARGA)
    # Só agora o monolito envia os dados para o banco.
    # O dado cru (Camada Bronze) nunca chega ao banco, apenas o resultado final.

    print("-> Iniciando a fase de Carga (Load) direto para a tabela final...")
    credenciais = service_account.Credentials.from_service_account_file('credenciais_bq.json')
    projeto_gcp = credenciais.project_id

    tabela_destino = 'meu_dataset_bruto.fct_contagem_estados_br_monolito'

    pandas_gbq.to_gbq(
        df_agrupado,
        destination_table=tabela_destino,
        project_id=projeto_gcp,
        credentials=credenciais,
        if_exists='replace'
    )
    print("✅ Execução do Monolitico concluída.")

if __name__ == "__main__":
    executar_pipeline_monolitico()