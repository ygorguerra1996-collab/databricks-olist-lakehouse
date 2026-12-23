from pyspark.sql import functions as F


def validate(df, rules): ## pede o df e as regras que estão na tabela da 03_silver. Essa função vai retornar dois dataframes, o enriched orders limpo e o arquivo de quarentena, que consta só as linhas problematicas/ sujas
    """
    rules: dict {nome_da_regra: expressão SQL que deve ser verdadeira}
    Devolve (linhas_validas, linhas_invalidas).
    """
    # uma coluna por regra: devolve o nome da regra se a linha falhar, senão nulo
    # coalesce(..., False): condição nula conta como falha
    failed = [
        F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name)) ## when é o case when do spark. ele pede (teste, valor se verdadeiro)... o '~' é o NOT do spark. Nesse caso ele ta invertendo o RESULTADO do coalesce não ele em si.
        ## ou seja, caso o resultado NÃO seja maior que zero por exemplo, ele vai retornar o nome da regra
        ## F.expr é uma forma de transformar uma string em texto SQL. é uma forma de conseguir interpretar as regras que deixamos em texto puro la no script da 03_silver, o qual esses testes vão rodar.
        for name, expr in rules.items()
    ] ## por fim, failed vai ser uma lista de strings, onde cada string vai ser o nome da regra que falhou, e null onde o teste tiver passado

    # junta as colunas numa lista por linha e tira os nulos
    # sobra só a lista das regras que a linha violou
    flagged = df.withColumn("_failed_rules", F.array_compact(F.array(*failed))) ##f.array cria uma lista com os 5 argumentos de failed. que é uma lista de strings que vai apontar os testes que falharam. O F.array compact, vai retirar os nulls, ja que a lista vai retornar null onde o teste passar. ou seja, estamos deixando uma coluna do lado mostrando quais testes falharam, para identificação, no dataframe da enriched.

    # lista vazia = linha válida
    valid = flagged.filter(F.size("_failed_rules") == 0).drop("_failed_rules") ##valid vai ser o dataframe que contem só as que passaram em todos os textes, ou seja, a coluna _failed_rules não tem nada escrito. e depois ele dropa essa coluna do dataframe

    # lista com algo = linha inválida (mantém a coluna para mostrar o motivo)
    invalid = flagged.filter(F.size("_failed_rules") > 0) ## invalid vai ser só as linhas em que essa coluna tem algo escrito, ou seja, as linhas que falharam em algum teste.

    return valid, invalid