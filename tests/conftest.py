## esse codigo cria uma sessão spark para conseguir usar no codigo  test_quality.py. Como ele vai ser usado no github actions, não é como no databricks que já fornece o spark. então precisamos criar por aqui, e por isso as funções daquele arquivo tem o spark como parametro. Ou seja aqui estamos criando o spark para o github actions usar nos testes

import pytest
from pyspark.sql import SparkSession

## em resumo, esse código abaixo esta criando a sessão spark, e dizendo como ela funcionará: Quantos nucleos, partições, etc. e entregando a sessão 
## aos testes, qunado terminam, para-se o spark. E esse 'spark' é o que está sendo entregue no código dos testes. para eles conseguirem rodar no spark dentro do
## github, já que não tem databricks lá (o databricks já entrega o spark para nós)

@pytest.fixture(scope="session")   # fixture = algo pronto que os testes recebem; "session" = criado uma vez só
def spark():
    session = (
        SparkSession.builder.master("local[2]")        # roda o Spark na própria máquina, com 2 núcleos
        .appName("tests")                              # nome da sessão, só para identificar
        .config("spark.sql.shuffle.partitions", "2")   # usa 2 partições nos shuffles (o padrão, 200, deixaria os testes lentos)
        .config("spark.ui.enabled", "false")           # desliga a interface web do Spark, que não é necessária
        .getOrCreate()                                 # cria a sessão (ou reaproveita uma que já exista)
    )
    yield session     # entrega a sessão aos testes
    session.stop()    # quando todos os testes terminam, desliga o Spark
