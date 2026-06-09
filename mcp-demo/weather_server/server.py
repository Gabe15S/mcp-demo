"""
====================================================================================================
MÓDULO DE SERVIÇO: WEATHER PROBABILITY SERVER (INTEGRAÇÃO FASTMCP E OPEN-METEO)
====================================================================================================

Este script constrói um servidor de ferramentas baseado no protocolo Model Context Protocol (MCP) 
utilizando o framework 'FastMCP'. O objetivo prático deste ecossistema é estender as capacidades de 
Modelos de Linguagem (LLMs) ou sistemas automatizados, permitindo que eles consumam dados meteorológicos 
em tempo real, analisem registros históricos e calculem previsões probabilísticas complexas de 
precipitação (chuva).

O microsserviço conecta-se de forma assíncrona/síncrona a três APIs distintas do ecossistema Open-Meteo:
1. Geocoding API: Traduz strings de texto de cidades em coordenadas geográficas precisas (Latitude/Longitude).
2. Forecast API: Consome previsões de tempo futuro em tempo de execução (limite de 1 a 16 dias).
3. Archive API: Acessa bancos de dados históricos meteorológicos com retroatividade de até ~80 anos.

Conceitos de Engenharia de Dados e Infraestrutura Abordados:
- Model Context Protocol (MCP): Protocolo aberto que padroniza como aplicações fornecem contexto (dados, 
  prompts, ferramentas) para modelos de IA generativa de forma segura e encapsulada.
- Componentização de Ferramentas via Decoradores: O uso do decorador `@mcp.tool` expõe funções Python comuns 
  como esquemas JSON estruturados legíveis para agentes de inteligência artificial.
- Reduções e Combinações de Dados (Data Fusion): O método `calculate_rain_probability` implementa uma lógica 
  de fusão de dados baseada em pesos lineares (Ponderação), unificando amostragens históricas de um loop retroativo 
  de 5 anos (60% ou 80% de peso) com indicadores matemáticos preditivos futuros (40% ou 20% de peso).
- Tolerância a Falhas por Isolamento Síncrono: Uso de blocos try/except cirúrgicos dentro de estruturas de laço 
  para garantir o escoamento contínuo do pipeline mesmo quando requisições HTTP individuais falharem.
"""

import requests
from datetime import datetime, timedelta
from typing import Optional
from fastmcp import FastMCP

# ==================================================================================================
# INICIALIZAÇÃO DO SERVIDOR FASTMCP
# ==================================================================================================
# Instancia o contêiner central do servidor MCP que registrará e gerenciará o ciclo de vida das ferramentas.
# O nome fornecido é repassado como metadado de identificação para os clientes conectados (ex: Claude Desktop).
mcp = FastMCP("Weather Probability Server 🌤️")


def _geocode_location(location: str) -> Optional[dict]:
    """
    Função de Apoio (I/O Bound): Traduz o nome de texto de uma localização geográfica em coordenadas reais.

    Esta função atua como um gateway de infraestrutura interna (não exposta diretamente como ferramenta). 
    Ela consome a API de Geocodificação do Open-Meteo para obter os pontos decimais de Latitude e Longitude, 
    essenciais para o funcionamento dos demais endpoints climáticos.

    Parâmetros de Entrada (Inputs):
    ------------------------------
    location : str
        Uma string literal representando o nome de uma cidade ou localidade (ex: "São Paulo", "London, UK").
        - Iteração/Origem: Injetada como primeiro argumento de chamada em qualquer uma das três ferramentas principais.

    Mapeamento de Fluxos Internos e Estruturas de Dados:
    1. Define o dicionário de parâmetros de query `params` para a API Rest. O campo `"count": 1` restringe a 
       resposta ao primeiro resultado de maior relevância encontrado pelo algoritmo de busca.
    2. O bloco `try/except Exception` envolve a requisição HTTP. Qualquer falha de timeout, DNS ou queda do servidor 
       faz com que o fluxo desvie para o bloco `except`, devolvendo de forma segura o tipo nulo `None`.
    3. `response.raise_for_status()` valida a resposta de rede. Se retornar códigos de erro HTTP (como 400 ou 500), 
       força a interrupção e joga para a captura de exceção.
    4. `data.get("results")`: Verifica a existência da chave de dados. Se a API retornar uma lista vazia ou não encontrar 
       a cidade informada, a condicional `if not data.get("results"):` avalia como verdadeira e o ponteiro retorna `None`.
    5. `data["results"][0]`: Acessa o primeiro elemento indexável da lista de resultados e monta um dicionário limpo.

    Parâmetros de Saída (Outputs / Retornos de Amostragem):
    ------------------------------------------------------
    Retorno com Sucesso -> dict:
        Um dicionário contendo as coordenadas em ponto flutuante (float) e metadados strings de validação.
        Exemplo de Saída:
        {
            "latitude": -23.5475,
            "longitude": -46.63611,
            "name": "São Paulo",
            "country": "Brazil"
        }
    Retorno com Falha/Inexistente -> None:
        Retorna o tipo primitivo nulo `None` indicando falha na geolocalização.
    """
    geocode_url = "https://geocoding-api.open-meteo.com/v1/search"
    params = {
        "name": location,
        "count": 1,
        "language": "en",
        "format": "json"
    }

    try:
        # Dispara requisição HTTP GET síncrona com timeout rígido de 10 segundos contra travamentos de rede
        response = requests.get(geocode_url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        # Validação de segurança sobre o payload de dicionários aninhados retornado
        if not data.get("results"):
            return None

        # Captura cirúrgica do primeiro registro (Índice 0) do vetor de resultados
        result = data["results"][0]
        return {
            "latitude": result["latitude"],
            "longitude": result["longitude"],
            "name": result["name"],
            "country": result.get("country", "") # .get com fallback para string vazia previne erros de KeyError
        }
    except Exception:
        # Captura genérica de falhas para blindagem do runtime da aplicação
        return None


def _weather_code_to_description(code: int) -> str:
    """
    Função de Apoio (CPU Bound): Traduz os códigos numéricos climáticos oficiais da WMO para strings legíveis.

    Esta tabela de mapeamento estática traduz os inteiros padronizados pela Organização Meteorológica Mundial (WMO) 
    em descrições textuais amigáveis em inglês para consumo do usuário final ou do agente conversacional.

    Parâmetros de Entrada (Inputs):
    ------------------------------
    code : int
        Um número inteiro correspondente ao código climático da WMO capturado no payload da API (ex: 0, 3, 63, 95).

    Lógica Operacional e Estruturas de Dados:
    1. Instancia o dicionário estruturado `weather_codes` mapeando inteiros chaves (`int`) para valores textuais (`str`).
    2. Utiliza o método nativo de dicionários `weather_codes.get(code, "Unknown")`. Se o código numérico 
       informado existir nas chaves do dicionário, devolve sua string correspondente. Caso seja enviado um código 
       não tabelado, o método faz o fallback e retorna a string padrão `"Unknown"`, impedindo quebras por exceção.

    Parâmetros de Saída (Outputs / Retornos de Amostragem):
    ------------------------------------------------------
    Retorno -> str:
        Uma string contendo a descrição literal da condição do tempo.
        - Exemplo com `code=0` -> Retorna: `"Clear"`
        - Exemplo com `code=63` -> Retorna: `"Rain"`
        - Exemplo com `code=999` -> Retorna: `"Unknown"`
    """
    weather_codes = {
        0: "Clear", 1: "Mainly Clear", 2: "Partly Cloudy", 3: "Overcast",
        45: "Foggy", 48: "Foggy", 51: "Light Drizzle", 53: "Drizzle",
        55: "Heavy Drizzle", 61: "Light Rain", 63: "Rain", 65: "Heavy Rain",
        71: "Light Snow", 73: "Snow", 75: "Heavy Snow", 77: "Snow Grains",
        80: "Light Showers", 81: "Showers", 82: "Heavy Showers",
        85: "Light Snow Showers", 86: "Snow Showers", 95: "Thunderstorm",
        96: "Thunderstorm with Hail", 99: "Thunderstorm with Hail"
    }
    return weather_codes.get(code, "Unknown")


@mcp.tool
def get_weather_forecast(location: str, days_ahead: int = 7) -> str:
    """
    Ferramenta MCP (I/O Bound): Consulta e formata a previsão meteorológica futura de uma localidade.

    Exposta ao ecossistema MCP via decorador `@mcp.tool`, esta função consome previsões preditivas do Open-Meteo, 
    extraindo variáveis diárias e gerando um relatório em formato de string estruturada com emoticons.

    Parâmetros de Entrada (Inputs):
    ------------------------------
    location : str
        String contendo o nome da localidade (ex: "Miami", "Paris, FR").
    days_ahead : int (Opcional)
        Número inteiro determinando a janela de dias futuros para a previsão. O padrão é `7` e o limite físico 
        aceito pela API é de `1` a `16`.

    Lógica Operacional e Processamento do Laço Iterativo (`range`):
    1. **Validação de Fronteira Lógica (Guard Clause)**: Se o inteiro de dias estiver fora do intervalo permitido 
       (`days_ahead < 1` ou `> 16`), aborta imediatamente e retorna uma mensagem descritiva de erro em string.
    2. **Resolução de Coordenadas**: Invoca `_geocode_location(location)`. Se o retorno for nulo (`not coords`), 
       interrompe o fluxo informando a impossibilidade de localização.
    3. **Estruturação de Query Strings**: Configura as unidades para o padrão imperial (`fahrenheit` e `inch`) conforme 
       definido na chamada original do script e requisita as propriedades na chave `"daily"`.
    4. **Processamento do Loop de Resumos (`for i in range(days_ahead)`)**:
       - O laço gera uma sequência iterável de índices de inteiros que vai de `0` até o limite exclusivo de `days_ahead`.
       - A cada iteração `i`, o algoritmo acessa os vetores paralelos contidos no dicionário `daily` de resposta 
         (ex: `daily["time"][i]`, `daily["temperature_2m_max"][i]`), extraindo os dados de cada dia sequencialmente.
       - Invoca `_weather_code_to_description` injetando o código do índice atual para traduzir o estado do céu.
       - Concatena as informações linha por linha na string acumuladora `forecast` utilizando caracteres e emojis estruturais.

    Parâmetros de Saída (Outputs / Retornos de Amostragem):
    ------------------------------------------------------
    Retorno -> str:
        Uma string longa contendo o relatório estruturado completo formatado ou uma mensagem descritiva de erro.
        Exemplo de Saída com Sucesso (`days_ahead=2`):
        "Weather Forecast for London, United Kingdom (2 days):

        📅 2026-06-09:
           🌡️  52.1°F - 68.4°F
           ☁️  Partly Cloudy
           💧 Precipitation: 0.00 in

        📅 2026-06-10:
           🌡️  55.3°F - 70.1°F
           ☁️  Rain
           💧 Precipitation: 0.15 in
        "
    """
    # Validação do intervalo numérico aceito pelas regras de negócio da API
    if days_ahead < 1 or days_ahead > 16:
        return "Error: days_ahead must be between 1 and 16"

    # Conversão de texto para coordenadas via chamada de apoio
    coords = _geocode_location(location)
    if not coords:
        return f"Error: Could not find location '{location}'"

    forecast_url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": coords["latitude"],
        "longitude": coords["longitude"],
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,weather_code",
        "forecast_days": days_ahead,
        "temperature_unit": "fahrenheit",
        "precipitation_unit": "inch"
    }

    try:
        response = requests.get(forecast_url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        daily = data["daily"]
        # Inicializa a string que acumulará o texto final do relatório
        forecast = f"Weather Forecast for {coords['name']}, {coords['country']} ({days_ahead} days):\n\n"

        # Laço síncrono que navega indexando os arrays lineares retornados pela API
        for i in range(days_ahead):
            date = daily["time"][i] # Captura string da data (ex: "2026-06-09")
            temp_max = daily["temperature_2m_max"][i] # Captura float da temperatura máxima
            temp_min = daily["temperature_2m_min"][i] # Captura float da temperatura mínima
            precip = daily["precipitation_sum"][i] # Captura float do volume de chuva
            weather_code = daily["weather_code"][i] # Captura inteiro do código WMO
            conditions = _weather_code_to_description(weather_code) # Tradução do código para texto

            # Montagem incremental e concatenação de strings do layout
            forecast += f"📅 {date}:\n"
            forecast += f"   🌡️  {temp_min}°F - {temp_max}°F\n"
            forecast += f"   ☁️  {conditions}\n"
            forecast += f"   💧 Precipitation: {precip} in\n\n"

        return forecast

    except Exception as e:
        return f"Error fetching forecast: {str(e)}"


@mcp.tool
def get_historical_weather(location: str, date: str) -> str:
    """
    Ferramenta MCP (I/O Bound): Extrai e relata dados climáticos reais ocorridos em uma data específica do passado.

    Esta ferramenta interage com a API de arquivos históricos (Archive API) do Open-Meteo para auditar as 
    condições exatas de temperatura e chuva ocorridas em um dia retroativo na história.

    Parâmetros de Entrada (Inputs):
    ------------------------------
    location : str
        String com o nome da localidade (ex: "Rio de Janeiro", "Tokyo").
    date : str
        String contendo a data alvo obrigatoriamente formatada no padrão ISO `"YYYY-MM-DD"` (ex: "1998-10-25").

    Lógica Operacional e Validações Cronológicas (`datetime`):
    1. **Validação de Formato Textual**: O código tenta converter a string `date` em um objeto real de tempo via 
       `datetime.strptime(date, "%Y-%m-%d")`. Caso o usuário envie formatos inválidos (como "15/06/2023" ou textos), 
       um erro de tipo `ValueError` é capturado pelo bloco `except ValueError`, retornando um aviso de formatação incorreta.
    2. **Validação de Futuro**: Compara o objeto `target_date` gerado contra o tempo atual do sistema (`datetime.now()`). 
       Se a data fornecida for maior (estiver no futuro), barra a execução orientando a utilização da ferramenta preditiva.
    3. **Validação de Limite Físico Histórico**: Avalia se a data solicitada ultrapassa a barreira operacional de 80 anos 
       retroativos executando uma subtração temporal através de `timedelta(days=365*80)`.
    4. **Consumo e Indexação Única**: Como a consulta é realizada fixando o início (`start_date`) e o fim (`end_date`) 
       na mesma data de texto, a API retorna listas contendo um único elemento. Por essa razão, os dados são extraídos 
       forçando o índice zero estático: `daily["temperature_2m_max"][0]`.
    5. **Condicional de Encerramento**: Avalia o volume de precipitação (`precip > 0`). Se for verdadeiro, adiciona 
       uma linha de confirmação de chuva; caso contrário, carimba que o dia foi seco.

    Parâmetros de Saída (Outputs / Retornos de Amostragem):
    ------------------------------------------------------
    Retorno -> str:
        Uma string contendo o sumário climático do dia histórico consultado ou strings descritivas de erro de validação.
        Exemplo de Saída com Sucesso:
        "Historical Weather for San Francisco, United States on 2023-06-15:

        🌡️  Temperature: 51.5°F - 64.2°F
        ☁️  Conditions: Mainly Clear
        💧 Precipitation: 0.00 in

        ☀️  No precipitation on this date"
    """
    try:
        # Conversão de tipo: String de texto para Objeto Nativo Datetime
        target_date = datetime.strptime(date, "%Y-%m-%d")
        
        # Teste de fronteira cronológica contra o tempo atual do sistema
        if target_date > datetime.now():
            return f"Error: Date {date} is in the future. Use get_weather_forecast for future dates."

        # Teste de escopo histórico limite suportado pelos servidores de armazenamento climático
        if target_date < datetime.now() - timedelta(days=365*80):
            return f"Error: Date {date} is too far in the past. Historical data available for ~80 years."

    except ValueError:
        # Captura e tratamento de erros de digitação de formato de string de data
        return f"Error: Invalid date format '{date}'. Use YYYY-MM-DD format."

    # Resolução de coordenadas geográficas via função de apoio
    coords = _geocode_location(location)
    if not coords:
        return f"Error: Could not find location '{location}'"

    historical_url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": coords["latitude"],
        "longitude": coords["longitude"],
        "start_date": date,
        "end_date": date,
        "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,weather_code",
        "temperature_unit": "fahrenheit",
        "precipitation_unit": "inch"
    }

    try:
        response = requests.get(historical_url, params=params, timeout=10)
        response.raise_for_status()
        data = response.json()

        daily = data["daily"]
        # Extração de dados indexada rigidamente no índice zero [0], pois a janela compreende apenas um dia
        temp_max = daily["temperature_2m_max"][0]
        temp_min = daily["temperature_2m_min"][0]
        precip = daily["precipitation_sum"][0]
        weather_code = daily["weather_code"][0]
        conditions = _weather_code_to_description(weather_code)

        # Construção da string de resposta textual
        result = f"Historical Weather for {coords['name']}, {coords['country']} on {date}:\n\n"
        result += f"🌡️  Temperature: {temp_min}°F - {temp_max}°F\n"
        result += f"☁️  Conditions: {conditions}\n"
        result += f"💧 Precipitation: {precip} in\n"

        # Bifurcação condicional lógica baseada no limiar de volume de chuva detectado
        if precip > 0:
            result += f"\n✅ It rained on this date ({precip} inches)"
        else:
            result += f"\n☀️  No precipitation on this date"

        return result

    except Exception as e:
        return f"Error fetching historical weather: {str(e)}"


@mcp.tool
def calculate_rain_probability(location: str, date: str) -> str:
    """
    Ferramenta MCP (I/O Bound): Executa uma análise estatística de probabilidade ponderada de chuva.

    Esta ferramenta combina o passado e o futuro de forma algorítmica. Ela varre de forma sequencial os 
    últimos 5 anos da história para aquela mesma data específica, calcula a taxa de recorrência histórica 
    de precipitação e, em seguida, cruza esse valor com a previsão meteorológica atual (se a data estiver 
    dentro da janela de 16 dias), aplicando pesos matemáticos ponderados para definir um indicador percentual final.

    Parâmetros de Entrada (Inputs):
    ------------------------------
    location : str
        String com o nome do município/cidade que será auditado.
    date : str
        String contendo a data futura alvo da análise no formato `"YYYY-MM-DD"`.

    Lógica Operacional e Computacional dos Laços e Reduções Estatísticas:
    1. **Validação e Cálculo de Delta de Dias (`days_ahead`)**: Converte a string de entrada para objeto date e calcula a 
       distância em dias inteiros entre a meta e o dia de hoje (`target_date_only - today`). Se a data for retroativa, 
       orienta a chamada do método de histórico. Se for superior a 16 dias, bloqueia devido à restrição física de previsão.
    2. **Loop de Amostragem Retroativa Sequencial (`for year_offset in range(1, 6)`)**:
       - O laço `range(1, 6)` produz sequencialmente os inteiros `1, 2, 3, 4, 5`.
       - A cada ciclo, o método `target_date.replace(year=...)` reconstrói a data recuando exatamente o número de anos 
         do deslocamento corrente (ex: se a meta for 15-06-2027, buscará 15-06-2026, 15-06-2025, etc.).
       - Dispara chamadas de rede individuais para a Archive API para extrair o valor da chuva naquele dia histórico.
       - **Isolamento de Falha Contido (Try/Except Interno)**: Se uma das chamadas falhar ou um ano específico retornar erro, 
         o comando `continue` é acionado de forma síncrona. Isso instrui o interpretador Python a ignorar o restante do bloco 
         deste ciclo e saltar imediatamente para o próximo ano da contagem, impedindo que a queda de um servidor corrompa todo o cálculo.
       - Armazena as leituras numéricas de chuva na lista acumuladora `historical_precip`.
    3. **Cálculo da Probabilidade Histórica**:
       - `rainy_days = sum(1 for p in historical_precip if p > 0.01)`: Uma expressão geradora que percorre a lista de medições. 
         Cada dia com registro de precipitação estritamente maior que 0.01 polegadas contabiliza o valor inteiro `1`. O método 
         `sum()` totaliza esses dias chuvosos.
       - `historical_prob = (rainy_days / len(historical_precip)) * 100`: Divide os dias chuvosos capturados pelo total de anos 
         válidos coletados com sucesso, obtendo a taxa percentual de ocorrência.
    4. **Coleta de Dados de Previsão Recente**: Se o delta de dias estiver contido no threshold (`days_ahead <= 16`), consome a 
       Forecast API extraindo o volume esperado para o dia alvo acessando o índice correspondente à distância temporal: `days_ahead`.
    5. **Algoritmo de Fusão Ponderada (Ponderação Climatológica)**:
       - Se houver dados históricos e previsão disponíveis simultaneamente, aplica uma regra de pesos dinâmicos:
         - **Cenário Previsão Chuvosa (`forecast_precip > 0.01`)**: A previsão assume peso de 40% (`0.4`) e o histórico 60% (`0.6`). 
           A fórmula executa: `(historical_prob * 0.6) + (100 * 0.4)`.
         - **Cenário Previsão Seca**: O modelo reduz a influência da previsão para 20% (`0.2`) e eleva o peso dos padrões 
           históricos locais para 80% (`0.8`). A fórmula executa: `(historical_prob * 0.8) + (0 * 0.2)`.
    6. **Classificação Categórica por Limiar**: Avalia o valor consolidado final (`combined_prob`) aplicando regras condicionais 
       de decisão para anexar uma recomendação comportamental em formato de texto (Acima de 70% = Alta probabilidade, etc.).

    Parâmetros de Saída (Outputs / Retornos de Amostragem):
    ------------------------------------------------------
    Retorno -> str:
        Uma string contendo um parecer analítico estatístico consolidado completo.
        Exemplo de Saída:
        "Rain Probability Analysis for San Francisco, United States on 2026-06-15:

        📊 Historical Average (last 5 years):
           • Rain probability: 20.0%
           • Average precipitation: 0.02 in

        🔮 Forecast Prediction:
           • Expected precipitation: 0.00 in
           • Forecast indicates: No rain expected

        🎯 Combined Probability:
           • Rain probability: 16.0%
           • Based on: 80% historical patterns, 20% forecast

        ☀️  Low probability of rain - looks promising!"
    """
    try:
        # Conversão de tipo de entrada para verificação lógica cronológica
        target_date = datetime.strptime(date, "%Y-%m-%d")
        today = datetime.now().date()
        target_date_only = target_date.date()

        # Bloqueio de negócio: impede que datas passadas entrem no cálculo probabilístico futuro
        if target_date_only < today:
            return f"Error: Date {date} is in the past. Use get_historical_weather for past dates."

        # Determinação da distância de dias entre a execução atual e a data alvo
        days_ahead = (target_date_only - today).days

        # Restrição física do modelo: limites da API de previsão meteorológica
        if days_ahead > 16:
            return f"Error: Date {date} is more than 16 days away. Forecast data only available up to 16 days."

    except ValueError:
        return f"Error: Invalid date format '{date}'. Use YYYY-MM-DD format."

    # Resolução de metadados geográficos da localidade informada
    coords = _geocode_location(location)
    if not coords:
        return f"Error: Could not find location '{location}'"

    result = f"Rain Probability Analysis for {coords['name']}, {coords['country']} on {date}:\n\n"

    # ==============================================================================================
    # BLOCO 1: COLETA E COMPILAÇÃO DOS DADOS HISTÓRICOS RETROATIVOS (LOOP ANUAL DE 5 ANOS)
    # ==============================================================================================
    historical_precip = []
    # Laço iterativo síncrono que varre sequencialmente o passado de 1 a 5 anos atrás
    for year_offset in range(1, 6):
        try:
            # Substituição dinâmica do ano do objeto preservando dia e mês originais
            historical_date = target_date.replace(year=target_date.year - year_offset)
            historical_date_str = historical_date.strftime("%Y-%m-%d")

            historical_url = "https://archive-api.open-meteo.com/v1/archive"
            params = {
                "latitude": coords["latitude"],
                "longitude": coords["longitude"],
                "start_date": historical_date_str,
                "end_date": historical_date_str,
                "daily": "precipitation_sum"
            }

            hist_response = requests.get(historical_url, params=params, timeout=10)
            if hist_response.status_code == 200:
                hist_data = hist_response.json()
                # Captura o valor float da precipitação acumulada do dia e insere no vetor local
                precip = hist_data["daily"]["precipitation_sum"][0]
                historical_precip.append(precip)
        except Exception:
            # Mecanismo de Isolamento: falhas de requisição pulam o ano atual sem travar o pipeline mestre
            continue

    # Processamento estatístico de redução sobre o vetor de dados históricos coletados
    if historical_precip:
        # Expressão geradora inline: contabiliza quantos dias ultrapassaram o threshold mínimo de chuva de 0.01 in
        rainy_days = sum(1 for p in historical_precip if p > 0.01)
        # Cálculo aritmético da porcentagem de frequência e média simples
        historical_prob = (rainy_days / len(historical_precip)) * 100
        avg_precip = sum(historical_precip) / len(historical_precip)

        result += f"📊 Historical Average (last {len(historical_precip)} years):\n"
        result += f"   • Rain probability: {historical_prob:.1f}%\n"
        result += f"   • Average precipitation: {avg_precip:.2f} in\n\n"
    else:
        historical_prob = None
        result += "📊 Historical data: Not available\n\n"

    # ==============================================================================================
    # BLOCO 2: CAPTURA DO INDICADOR PREDICTIVO ATUAL DE TENDÊNCIA FUTURA
    # ==============================================================================================
    forecast_precip = None
    if days_ahead <= 16:
        forecast_url = "https://api.open-meteo.com/v1/forecast"
        params = {
            "latitude": coords["latitude"],
            "longitude": coords["longitude"],
            "daily": "precipitation_sum",
            # Garante que a requisição traga dias suficientes para cobrir a distância calculada
            "forecast_days": min(days_ahead + 1, 16)
        }

        try:
            forecast_response = requests.get(forecast_url, params=params, timeout=10)
            if forecast_response.status_code == 200:
                forecast_data = forecast_response.json()
                # Indexação dinâmica: extrai o valor contido na exata posição dos dias à frente calculados
                forecast_precip = forecast_data["daily"]["precipitation_sum"][days_ahead]

                result += f"🔮 Forecast Prediction:\n"
                result += f"   • Expected precipitation: {forecast_precip:.2f} in\n"
                if forecast_precip > 0.01:
                    result += f"   • Forecast indicates: Rain likely\n\n"
                else:
                    result += f"   • Forecast indicates: No rain expected\n\n"
        except Exception:
            result += "🔮 Forecast data: Not available\n\n"

    # ==============================================================================================
    # BLOCO 3: ALGORITMO DE FUSÃO DATA-FUSION E COMPOSIÇÃO DOS PERCENTUAIS DE PESO PONDERADOS
    # ==============================================================================================
    if historical_prob is not None and forecast_precip is not None:
        # Tomada de decisão matemática: estabelece pesos assimétricos com base na iminência de chuva detectada
        forecast_weight = 0.4 if forecast_precip > 0.01 else 0.2
        historical_weight = 1 - forecast_weight # O peso histórico herda complementarmente o restante (0.6 ou 0.8)

        # Equação de combinação ponderada linear
        combined_prob = (historical_prob * historical_weight) + (100 * forecast_weight if forecast_precip > 0.01 else 0)

        result += f"🎯 Combined Probability:\n"
        result += f"   • Rain probability: {combined_prob:.1f}%\n"
        result += f"   • Based on: {historical_weight*100:.0f}% historical patterns, {forecast_weight*100:.0f}% forecast\n\n"

        # Árvore de classificação condicional para recomendações comportamentais finais
        if combined_prob >= 70:
            result += "☔ High probability of rain - plan accordingly!"
        elif combined_prob >= 40:
            result += "🌦️  Moderate chance of rain - have a backup plan"
        else:
            result += "☀️  Low probability of rain - looks promising!"

    elif historical_prob is not None:
        # Bloco de escape alternativo: executa o parecer caso os servidores de previsão futura estejam indisponíveis
        result += f"🎯 Probability Assessment:\n"
        result += f"   • Rain probability: {historical_prob:.1f}% (based on historical data only)\n\n"

        if historical_prob >= 70:
            result += "☔ Historically rainy - plan accordingly!"
        elif historical_prob >= 40:
            result += "🌦️  Historically moderate chance - have a backup plan"
        else:
            result += "☀️  Historically low chance - looks promising!"
    else:
        result += "⚠️  Insufficient data for probability calculation"

    return result


if __name__ == "__main__":
    # ==============================================================================================
    # GATILHO DE EXECUÇÃO DO CONTEINER DO SERVIDOR MCP
    # ==============================================================================================
    # Aciona o loop principal de runtime da biblioteca FastMCP através da entrada padrão (STDIN/STDOUT) 
    # ou de transporte SSE (Server-Sent Events). O servidor congela o script e aguarda requisições vindas 
    # dos clientes orquestradores externos para disparar a execução de qualquer uma das ferramentas mapeadas.
    mcp.run()