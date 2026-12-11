
# 1. URL da API de Localidades para todos os estados
url_estados <- "https://servicodados.ibge.gov.br/api/v1/localidades/estados"

# 2. Requisição GET
resposta <- httr::GET(url_estados)

# 3. Verificação e processamento
if (httr::status_code(resposta) == 200) {
  
  # 4. Parse do JSON
  dados_estados <- jsonlite::fromJSON(
    httr::content(resposta, as = "text", encoding = "UTF-8"),
    simplifyVector = TRUE
  )
  
  # 5. Extração, desaninhamento e seleção das colunas desejadas
  df_estados <- dados_estados |>
    dplyr::select(id, sigla, nome, regiao) |>
    tidyr::unnest_wider(regiao, names_sep = "_") |>
    dplyr::select(
      codigo_ibge = id,
      uf = sigla,
      estado = nome,
      regiao_nome = regiao_nome
    )
  
  # 6. Exibe o resultado
  print(df_estados)
  cat("Total de estados (UFs) encontrados:", nrow(df_estados), "\n")
  
} else {
  message("A requisição falhou. Status: ", httr::status_code(resposta))
}
