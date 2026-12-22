from pyspark.sql import functions as F


def validate(df, rules):
    """
    rules: dict {nome_da_regra: expressão SQL que deve ser verdadeira}
    Devolve (linhas_validas, linhas_invalidas).
    """
    # uma coluna por regra: devolve o nome da regra se a linha falhar, senão nulo
    # coalesce(..., False): condição nula conta como falha
    failed = [
        F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name))
        for name, expr in rules.items()
    ]

    # junta as colunas numa lista por linha e tira os nulos
    # sobra só a lista das regras que a linha violou
    flagged = df.withColumn("_failed_rules", F.array_compact(F.array(*failed)))

    # lista vazia = linha válida
    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules")

    # lista com algo = linha inválida (mantém a coluna para mostrar o motivo)
    invalid = flagged.filter(F.size("_failed_rules") > 0)

    return valid, invalid