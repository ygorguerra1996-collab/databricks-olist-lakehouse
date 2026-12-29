##esses testes são para ter certeza que a função validate, presente no src.quality está mandando para quarentena os dados que quebram as regras
##como os dados do olist são limpos, esse codigo abaixo gera dados ruins propositalmente (receita negativa etc) e valida que eles foram mandados para a quarentena.

from datetime import datetime

from src.quality import validate ## importa a funç~~ao validade do arquivo src.quality desse projeto

RULES = {
    "price_positive": "price > 0",
    "order_id_not_null": "order_id IS NOT NULL",
}


def make_df(spark, rows): ## recebe a sessão spark criada no conftest e uma lista de linhas
    return spark.createDataFrame(rows, "order_id string, price double") #cria o dataframe, e o segundo argumento é o schema dele. E devolve o dataframe pronto
## ou seja, só cria o dataframe com um schema 

## OBSERVE QUE NAS FUNÇÕES ABAIXO TODAS COMEÇAM COM 'TEST_' isso não é uma simples função... É uma forma de sinalizar ao python que queremos rodar um pytest.
## ele foi setado nos arquivos do requirements-dev.txt; pytest.ini; na pasta da raiz do github.

## O pytest é util aqui pois não queremos ter que rodar cada função na mão e ter uma resposta que precisamos analisar. Queremos que esses testes rodem automaticos via github actions a cada pull request. então ao começar com 'test_' sinalizamos que é um pytest e esses testes serão integrados... caso passem, badge verde no github, caso não, erro.


#esse proximo teste passa uma linha valida e garante que o retorno da função validate (que retorna a linha como validate se estiver correta) é 1 e o invalido 0
def test_valid_row_goes_to_valid(spark): 
    valid, invalid = validate(make_df(spark, [("A1", 50.0)]), RULES)
    assert valid.count() == 1 ##assert é uma função do python que faz uma comparação e se for falsa, dá um erro. sinalizando que o teste falhou
    assert invalid.count() == 0

#abaixo passamos um preço negativo e conferimos se o invalido volta como 1 (já que é um preço negativo)
def test_negative_price_goes_to_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", -5.0)]), RULES)
    assert valid.count() == 0
    assert invalid.count() == 1

#abaixo passamos preço 0 e garantimos que ele entra no invalid
def test_zero_price_is_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", 0.0)]), RULES)
    assert invalid.count() == 1

#abaixo passamos preço null e garantimos que ele entra no invalid
def test_null_price_is_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", None)]), RULES)
    assert invalid.count() == 1

#abaixo passamos order_id null e garantimos que ele entra no invalid
def test_null_order_id_is_invalid(spark):
    valid, invalid = validate(make_df(spark, [(None, 10.0)]), RULES)
    assert invalid.count() == 1

#abaixo passamos um preço negativo e conferimos se o invalido volta como 1 (já que é um preço negativo)
def test_invalid_row_names_the_broken_rule(spark):
    _, invalid = validate(make_df(spark, [("A1", -5.0)]), RULES)
    assert invalid.collect()[0]["_failed_rules"] == ["price_positive"]

#Testa uma linha que quebra duas regras ao mesmo tempo e confere se a validate registra as duas.
def test_row_breaking_two_rules_lists_both(spark):
    _, invalid = validate(make_df(spark, [(None, -5.0)]), RULES)
    broken = sorted(invalid.collect()[0]["_failed_rules"])
    assert broken == ["order_id_not_null", "price_positive"]

## passa varios valores validos e invalidos e confere se a validade e invalidade somados são iguais ao total
def test_valid_and_invalid_add_up_to_total(spark):
    df = make_df(spark, [("A1", 50.0), ("A2", -1.0), (None, 10.0), ("A4", None), ("A5", 7.5)])
    valid, invalid = validate(df, RULES)
    assert valid.count() == 2
    assert invalid.count() == 3
    assert valid.count() + invalid.count() == df.count()

#Testa que a coluna auxiliar _failed_rules aparece só na tabela de inválidas, e não na de válidas.
def test_helper_column_only_in_invalid(spark):
    valid, invalid = validate(make_df(spark, [("A1", 50.0), ("A2", -1.0)]), RULES)
    assert "_failed_rules" not in valid.columns
    assert "_failed_rules" in invalid.columns

##Testa a regra de datas: uma entrega antes da compra tem que ir para a quarentena, e um pedido ainda não entregue (data vazia) tem que passar.
def test_delivery_date_rule(spark):
    rules = {"delivery_not_before_purchase": "delivered IS NULL OR delivered >= purchase"}
    df = spark.createDataFrame(
        [
            (datetime(2018, 1, 10), datetime(2018, 1, 15)),  # ok
            (datetime(2018, 1, 10), None),                   # ainda não entregue, ok
            (datetime(2018, 1, 10), datetime(2018, 1, 5)),   # entregue antes da compra
        ],
        "purchase timestamp, delivered timestamp",
    )
    valid, invalid = validate(df, rules)
    assert valid.count() == 2
    assert invalid.count() == 1
