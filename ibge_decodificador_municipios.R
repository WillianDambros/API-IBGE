# Lista de UFs
url_ufs <- "https://servicodados.ibge.gov.br/api/v1/localidades/estados"
ufs <- jsonlite::fromJSON(httr::content(httr::GET(url_ufs), "text"))$sigla

# Loop
dicionario_brasil <- purrr::map_dfr(ufs, function(uf) {
  message("Processando: ", uf)
  url_uf <- paste0("https://servicodados.ibge.gov.br/api/v1/bngb/uf/", uf,
                   "/nomesgeograficos")
  resp <- httr::GET(url_uf)
  
  if (httr::status_code(resp) != 200) return(NULL)
  
  dados <- jsonlite::fromJSON(httr::content(resp, "text", encoding = "UTF-8"))
  props <- dados$features$properties
  
  # Garante que é data.frame
  if (!is.data.frame(props)) {
    props <- dplyr::bind_rows(
      lapply(props, function(x) as.data.frame(lapply(x, as.character))))
  }
  
  props |>
    dplyr::filter(stringr::str_detect(classe, "municipio")) |>
    dplyr::mutate(uf = uf) |>
    dplyr::select(uf, geocodigo, nomeGeografico, latitude, longitude)
})

cat("Total de municípios no Brasil:", nrow(dicionario_brasil), "\n")
