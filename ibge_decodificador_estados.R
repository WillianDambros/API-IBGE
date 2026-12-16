# =====================================================================
# IBGE — Dicionário de estados (UFs) brasileiros
# Versão autocontida: RETRY + timeout + validação + print corrigido
# Fonte: API de Localidades do IBGE (/api/v1/localidades/estados)
# =====================================================================


# =====================================================================
# 0. PACOTES
# =====================================================================
# install.packages(c("httr", "jsonlite", "dplyr", "tidyr"))

suppressPackageStartupMessages({
  library(httr)
  library(jsonlite)
  library(dplyr)
  library(tidyr)
})


# =====================================================================
# 1. CONFIGURAÇÕES
# =====================================================================
URL_ESTADOS <- "https://servicodados.ibge.gov.br/api/v1/localidades/estados"
TIMEOUT_SEG <- 300
TENTATIVAS  <- 3


# =====================================================================
# 2. REQUISIÇÃO (com retry e timeout)
# =====================================================================
message("Consultando lista de estados em: ", URL_ESTADOS)

resp <- httr::RETRY(
  verb       = "GET",
  url        = URL_ESTADOS,
  times      = TENTATIVAS,
  pause_base = 3,
  quiet      = TRUE,
  httr::timeout(TIMEOUT_SEG)
)

if (httr::status_code(resp) != 200) {
  stop("Falha ao consultar estados. Status: ", httr::status_code(resp))
}


# =====================================================================
# 3. PARSE E LIMPEZA
# =====================================================================
# A API devolve um array JSON com {id, sigla, nome, regiao:{...}}.
# Aqui:
#   - achatamos a coluna `regiao` (data.frame aninhado)
#   - ficamos só com o nome da região (as outras colunas você já pediu
#     para remover: regiao_codigo e regiao_sigla)
#   - renomeamos para nomes amigáveis e ordenamos por UF
dados <- jsonlite::fromJSON(
  httr::content(resp, "text", encoding = "UTF-8"),
  simplifyVector = TRUE
)

dicionario_estados_brasil <- dados |>
  dplyr::select(id, sigla, nome, regiao) |>
  tidyr::unnest_wider(regiao, names_sep = "_") |>
  dplyr::transmute(
    codigo_ibge = as.character(id),
    uf          = as.character(sigla),
    estado      = as.character(nome),
    regiao_nome = as.character(regiao_nome)
  ) |>
  dplyr::arrange(uf)


# =====================================================================
# 4. VALIDAÇÃO
# =====================================================================
cat("\n=== VALIDAÇÃO ===\n")
cat("Total de estados: ", nrow(dicionario_estados_brasil), "\n", sep = "")

if (nrow(dicionario_estados_brasil) != 27) {
  warning("Esperado 27 UFs, recebido ", nrow(dicionario_estados_brasil))
}

cat("\nDicionário de estados:\n")
print(dicionario_estados_brasil |> as.data.frame(), row.names = FALSE)
