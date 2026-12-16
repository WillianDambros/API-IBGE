# =====================================================================
# IBGE BNGB — Dicionário de municípios brasileiros
# Versão: filtro classe=municipio + UFs via API de Localidades +
#         print corrigido (sem n= em tibble)
# =====================================================================


# =====================================================================
# 0. PACOTES
# =====================================================================
suppressPackageStartupMessages({
  library(httr)
  library(jsonlite)
  library(purrr)
  library(dplyr)
  library(stringr)
})


# =====================================================================
# 1. CONFIGURAÇÕES
# =====================================================================
URL_LOCALIDADES <- "https://servicodados.ibge.gov.br/api/v1/localidades/estados"

TIMEOUT_SEG <- 300
TENTATIVAS  <- 3
PAUSA_UF    <- 0.5


# =====================================================================
# 1.1. LISTA DE UFs (via API de Localidades do IBGE)
# =====================================================================
message("Consultando lista de UFs em: ", URL_LOCALIDADES)

resp_ufs <- httr::RETRY(
  verb       = "GET",
  url        = URL_LOCALIDADES,
  times      = TENTATIVAS,
  pause_base = 3,
  quiet      = TRUE,
  httr::timeout(TIMEOUT_SEG)
)

if (httr::status_code(resp_ufs) != 200) {
  stop("Falha ao consultar lista de UFs. Status: ",
       httr::status_code(resp_ufs))
}

ufs_json <- jsonlite::fromJSON(
  httr::content(resp_ufs, "text", encoding = "UTF-8"),
  simplifyVector = TRUE
)

UFS <- sort(ufs_json$sigla)

message("UFs encontradas (", length(UFS), "): ",
        paste(UFS, collapse = ", "))

if (length(UFS) != 27) {
  warning("Esperado 27 UFs, recebido ", length(UFS), ". Prosseguindo mesmo assim.")
}


# =====================================================================
# 2. FUNÇÃO QUE PROCESSA UMA UF
# =====================================================================
processar_uf_bngb <- function(uf, tentativas = TENTATIVAS) {
  url <- paste0(
    "https://servicodados.ibge.gov.br/api/v1/bngb/uf/", uf,
    "/nomesgeograficos"
  )
  
  resp <- httr::RETRY(
    verb       = "GET",
    url        = url,
    query      = list(classe = "municipio"),
    times      = tentativas,
    pause_base = 3,
    quiet      = TRUE,
    httr::timeout(TIMEOUT_SEG)
  )
  
  status <- httr::status_code(resp)
  if (status != 200) {
    warning("[", uf, "] HTTP ", status)
    return(NULL)
  }
  
  txt   <- httr::content(resp, "text", encoding = "UTF-8")
  dados <- jsonlite::fromJSON(txt)
  
  props <- dados$features$properties
  if (is.null(props) || length(props) == 0) {
    warning("[", uf, "] resposta sem features")
    return(NULL)
  }
  
  if (!is.data.frame(props)) {
    props <- dplyr::bind_rows(
      lapply(props, function(x) {
        as.data.frame(lapply(x, as.character), stringsAsFactors = FALSE)
      })
    )
  }
  
  props |>
    dplyr::filter(stringr::str_detect(classe, "municipio")) |>
    dplyr::mutate(
      uf        = uf,
      latitude  = as.numeric(latitude),
      longitude = as.numeric(longitude)
    ) |>
    dplyr::select(uf, geocodigo, nomeGeografico,
                  latitude, longitude)
}


# =====================================================================
# 3. LOOP SOBRE TODAS AS UFs
# =====================================================================
message("Processando ", length(UFS), " UFs...")

lista_dicionarios <- purrr::map(UFS, function(uf) {
  message("  ", uf)
  Sys.sleep(PAUSA_UF)
  processar_uf_bngb(uf)
})
names(lista_dicionarios) <- UFS


# =====================================================================
# 4. DIAGNÓSTICO DE UFs FALTANTES
# =====================================================================
vazias <- names(lista_dicionarios)[
  sapply(lista_dicionarios, function(x) is.null(x) || nrow(x) == 0)
]

if (length(vazias) > 0) {
  warning("UFs com 0 municípios: ", paste(vazias, collapse = ", "))
} else {
  message("Todas as ", length(UFS), " UFs retornaram dados. OK.")
}


# =====================================================================
# 5. EMPILHAR EM UM ÚNICO DATA FRAME
# =====================================================================
dicionario_municipios_brasil <- dplyr::bind_rows(lista_dicionarios)

dicionario_municipios_brasil <- dicionario_municipios_brasil |>
  dplyr::mutate(
    geocodigo = as.character(geocodigo),
    uf        = as.character(uf)
  )


# =====================================================================
# 6. VALIDAÇÃO FINAL
# =====================================================================
cat("\n=== VALIDAÇÃO ===\n")
cat("Total de municípios:", nrow(dicionario_municipios_brasil), "\n")
cat("UFs com dados:       ", dplyr::n_distinct(dicionario_municipios_brasil$uf), "\n")

cat("\nMunicípios por UF:\n")
print(
  dicionario_municipios_brasil |>
    dplyr::count(uf, sort = TRUE) |>
    dplyr::rename(municipios = n) |>
    head(30) |>
    as.data.frame(),
  row.names = FALSE
)

cat("\nChecagem PR (Curitiba e Foz do Iguaçu):\n")
print(
  dicionario_municipios_brasil |>
    dplyr::filter(stringr::str_detect(nomeGeografico, "Curitiba|Foz do Iguaçu")) |>
    as.data.frame(),
  row.names = FALSE
)

cat("\nChecagem ES (Vitória e Vila Velha):\n")
print(
  dicionario_municipios_brasil |>
    dplyr::filter(stringr::str_detect(nomeGeografico, "Vitória|Vila Velha")) |>
    as.data.frame(),
  row.names = FALSE
)

# 1. Geocodigo duplicado?
dicionario_municipios_brasil |>
  dplyr::count(geocodigo) |>
  dplyr::filter(n > 1) |>
  print()

# 2. Mesmo nome dentro da mesma UF?
dicionario_municipios_brasil |>
  dplyr::count(uf, nomeGeografico) |>
  dplyr::filter(n > 1) |>
  print()

# 3. DF e Fernando de Noronha (PE)
dicionario_municipios_brasil |> dplyr::filter(uf == "DF")
dicionario_municipios_brasil |>
  dplyr::filter(uf == "PE", stringr::str_detect(nomeGeografico, "Noronha"))
