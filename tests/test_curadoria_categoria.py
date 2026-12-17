"""
CURADORIA — CATEGORIA VIGIADA (pipeline.curadoria_categoria), contra
títulos REAIS e contra produtos PARECIDOS que não podem ser segurados.

Decisão do Léo (03/11/2026): placa de vídeo, fonte, cooler/fans, monitor,
processador, placa-mãe, memória, SSD e gabinete só passam com aval (Fada
Promoções ou Nerd Ofertas). Notebook e PC gamer passam normal. "Tem que
pegar a categoria certa e não pegar outras categorias de produto."
MONITOR (decisão do Léo, 17/12/2026): TODO monitor de computador — até
então só o gamer, e de 17/11 a 17/12 passaram direto 54 monitores comuns e
portáteis no canal. O que não é tela segue fora.

  01  os 1.575 títulos reais de tests/dados/curadoria_titulos_reais.tsv
      (prévia pública dos canais, 26/10 → 03/11), um a um: 1.017 vigiados
      nas 9 categorias, 558 que passam — cada linha conferida à mão (eram
      956/619: em 17/12/2026 as 28 linhas de monitor comum, portátil e
      cabeçalho de monitores e as 33 de suporte de hardware — 30 para
      monitor, 3 para GPU — passaram a vigiadas, uma a uma)
  02  as 9 categorias aparecem no conjunto real, e cada uma com volume
  03  PARECIDOS que passam: monitor que não é tela, fonte
      de notebook/LED/água, cooler de praia, ventilador, SSD externo,
      gabinete de banheiro, processador de alimentos, cartão de memória,
      celular/TV/tablet que citam processador ou memória, notebook e PC
      gamer com RTX, periférico gamer, acessório de PC
  04  vigiados escritos de outro jeito: sem a palavra do produto (RTX,
      Ryzen, DDR4, NVMe, 80 Plus, Odyssey), em maiúsculas, com prefixo da
      fonte ("Voltando!", "➡️", "🔥"), chipset com soquete
  05  o título: cabeçalho na 1ª linha e produto na 2ª; só as 3 primeiras
      linhas contam; linha só de link é pulada; texto vazio/None
  06  o substantivo que vem PRIMEIRO decide (o resto do título é descrição)
  07  pureza: sem import de I/O, de banco, de Telegram ou de log
  08  LISTA: produtos distintos com preço; variante de cor/armazenamento/
      medida, sufixo de modelo e outro vendedor não contam
  09  a região do título (cabeçalho + linha do produto)
Decisão do Léo de 17/12/2026 (todo monitor de computador; suporte de
hardware), contra títulos REAIS do @fullpromotion de 03/11 a 17/12:
  10  todo monitor de computador, de toda marca: comum, portátil, smart,
      gamer, com prefixo da fonte
  11  as exceções: o que não é tela (saúde, energia, áudio, fone, relógio)
      e o monitor de bebê/infantil/para criança — que NÃO solta tela de PC
      (Hz, HDMI, DisplayPort… no título): essa continua vigiada
  12  suporte de HARDWARE (monitor, GPU, gabinete) entra na categoria do
      hardware; suporte de notebook, TV, periférico, cozinha e cadeira não
  13  notebook passa, com tela, Hz, RTX, SSD ou suporte no título
  14  fan e cooler de PC vigiados (o "360L" do water cooler é o radiador);
      fan de torcedor e a moto "Fan" passam
  15  AUDITORIA REPRODUZÍVEL no canal real (tests/dados/curadoria_monitor_
      canal.tsv, 476 títulos únicos do @fullpromotion de 03/11 a 17/12,
      conferidos à mão): todo título com "monitor", todo vigiado como
      monitor, todo suporte de hardware e TODO título com sinal de tela (Hz,
      polegadas, painel, HDMI…) SEM a palavra "monitor" — a busca do monitor
      que passaria por não ter a palavra: nenhum (são notebook, TV, cabo,
      hub, caixa de som…). O monitor sem a palavra só é reconhecido pelas
      linhas nomeadas (Odyssey, UltraGear…) e por "extensor de tela"

Execução (standalone, stdlib):  python3 tests/test_curadoria_categoria.py
"""
from __future__ import annotations

import ast
import collections
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from _harness_e5 import preparar, rodar, RAIZ, ler_fonte  # noqa: E402

preparar()

from pipeline import curadoria_categoria as cc  # noqa: E402
from pipeline.curadoria_categoria import categoria, titulo  # noqa: E402

_DADOS = os.path.join(RAIZ, "tests", "dados", "curadoria_titulos_reais.tsv")


def _reais():
    linhas = []
    with open(_DADOS, encoding="utf-8") as f:
        for n, linha in enumerate(f, 1):
            linha = linha.rstrip("\n")
            if not linha or linha.startswith("#"):
                continue
            cat, origem, texto = linha.split("\t")
            linhas.append((n, cat, origem, texto))
    return linhas


def test_01_titulos_reais_um_a_um(r):
    reais = _reais()
    r.check(len(reais) == 1575, "01.tamanho_do_conjunto", str(len(reais)))
    errados = [(n, origem, cat, categoria(texto), texto[:70])
               for n, cat, origem, texto in reais if categoria(texto) != cat]
    r.check(errados == [], "01.cada_titulo_real", "\n".join(map(str, errados[:20])))
    vig = sum(1 for _, cat, _, _ in reais if cat)
    r.check(vig == 1017 and len(reais) - vig == 558, "01.vigiados_e_livres",
            f"vigiados={vig} livres={len(reais) - vig}")


def test_02_as_nove_categorias_no_real(r):
    cont = collections.Counter(cat for _, cat, _, _ in _reais() if cat)
    r.check(set(cont) == cc.CATEGORIAS, "02.todas_as_categorias",
            str(sorted(set(cont) ^ cc.CATEGORIAS)))
    r.check(all(v >= 50 for v in cont.values()), "02.volume_por_categoria", str(cont))
    origens = {o.split("/")[0] for _, cat, o, _ in _reais() if cat}
    r.check({"promotom", "fumotom", "SamuelF3lipePromo", "nerdofertas",
             "fadapromos"} <= origens, "02.todas_as_fontes", str(origens))


# Produtos PARECIDOS que precisam passar normal (escritos à mão, como o
# dono pediu: "coloca o nome de outros produtos parecidos").
PASSAM = [
    # parecidos REAIS do @fullpromotion (17/11 → 17/12/2026) — no lugar dos
    # 8 monitores comuns que saíram daqui (decisão do Léo, 17/12/2026)
    "Monitores De Áudio Ativo Edifier R980t 24w Rms Home Studio Rca Cor Preto",
    "Toyster - Jogo de Memória: Stitch - Toyster - Disney - JAK - 4 Anos +",
    "10 etiquetas NFC NTAG215 NFC adesivos programáveis NFC etiqueta preta NFC | "
    "Compatível com memória Android e",
    "Processador Triturador De Alimentos New Oggi Mallory Cor Preto",
    "PetSafe Drinkwell Filtros de carbono de substituição, cerâmica para cães e "
    "gatos e filtros de fonte de água",
    "Vangoa Pedal de guitarra com fonte de alimentação isolada, pedaleira dobrável "
    "portátil de alumínio PD-M com",
    "Ssd Externo Portátil SanDisk Portable Drive 1Tb Usb-C 600Mb/s - Sdssde10-1T00-G25",
    "Ssd Portátil Sdssde30-2t00-g26 2 Tb Preto Sandisk",
    # "monitor" que não é tela
    "Monitor de Pressão Arterial de Braço Omron HEM-7156",
    "Monitor Cardíaco Polar H10",
    "Babá Eletrônica com Monitor de Vídeo 4.3",
    "Monitor de Áudio Edifier MR4 Par",
    "Monitor de Energia Smart Wi-Fi Tuya",
    "Monitor de Glicose FreeStyle Libre 2",
    "Fone In-Ear Monitor KZ ZSN Pro",
    "Lightbar para Monitor Gamer RGB",
    # parecidos REAIS do @fullpromotion (03/11 → 17/12/2026) — no lugar dos 3
    # suportes de hardware que saíram daqui (decisão do Léo, 17/12/2026)
    "ELG Suporte para Notebook 10 a 17,3 Polegadas Dobrável 10 Alturas Branco",
    "Suporte Para Notebook Ergonômico Branco Elevação Laptop Mesa Escritório",
    'SUPORTE DE TV MI-4280-PR DE 42"A 80"',
    "Suporte de Mesa para Fone Headset Controle Gamer Universal Elegante Minimalista",
    "Suporte Articulado NZXT Boom Arm para Microfone Gamer Capsule - AP-BOOMA-B1",
    "Cadeira de Escritório Suporte Lombar Ergonômico Malha Respirável Mesh",
    "Siskiyou Sports NFL Fan Bead Bracelet",
    "Bateria De Motos Honda Biz Cg Titan Fan Bros Xre 125 150 160",
    "Monitor Garmin Vivoactive 6 Verde 42 mm",
    "Babá Eletrônica VM481 Tela LCD 2.0 e Zoom Digital - Motorola",
    "Tp-Link Tapo C210 Câmera de Segurança Wi-Fi Interna 2K 3Mp, Rotação 360°, "
    "Babá Eletrônica",
    "Babá Eletrônica Monitor 2.4 Sem Fio Zoom Baby On Maxi Baby",
    "Base refrigerada para Notebook Cooler Master Notepal L1 Usb Preta",
    # fonte que não é de PC
    "Fonte de Alimentação para Notebook Dell 65W",
    "Fonte Carregador Universal Notebook 90W",
    "Fonte Chaveada 12V 30A 360W Bivolt",
    "Fonte para Fita LED 12V 5A",
    "Fonte de Água para Gatos Inox 2L com Filtro",
    "Fonte de Bancada Digital 30V 10A",
    "Fonte para Câmera CFTV 12V 2A",
    "Fonte USB 5V 2A Bivolt",
    # cooler/fan que não é de PC
    "Caixa Térmica Cooler 32 Litros Coleman",
    "Cooler Térmico 24 Latas com Alça",
    "Bolsa Térmica Cooler 12L",
    "Cooler Coleman 28 QT Azul",
    "Cooler para Notebook Base com 5 Fans RGB",
    "Base Cooler para Notebook 17 Polegadas",
    "Cooler para Celular Gamer Magnético",
    "Mini Cooler Portátil USB de Mesa",
    "Ventilador de Coluna Arno 40cm 8 Pás",
    "Ventilador de Mesa Mondial 30cm",
    "Climatizador de Ar Air Cooler 3,5L",
    "Bebedouro Water Cooler para Galão",
    "Cooler Externo para PS5 Slim",
    "Samsung Galaxy S23 FE (Fan Edition) 256GB",
    # SSD que não é de PC / acessório de SSD
    "SSD Externo Portátil Samsung T7 1TB USB 3.2",
    "SanDisk Extreme Portable SSD 2TB",
    "Case Gaveta para SSD M.2 NVMe USB-C",
    "Adaptador M.2 NVMe para PCIe x4",
    "Dissipador para SSD M.2 2280",
    "HD Externo Seagate 2TB USB 3.0",
    "Console PlayStation 5 Slim SSD 1TB",
    # gabinete que não é de PC
    "Gabinete para Banheiro com Cuba 60cm",
    "Gabinete de Cozinha Aéreo 120cm 3 Portas",
    "Gabinete para HD Externo 2.5 USB 3.0",
    # processador/memória que não são de PC
    "Processador de Alimentos Philips Walita 750W",
    "Multiprocessador Oster 3 em 1",
    "Cartão de Memória SanDisk Extreme 128GB microSDXC",
    "Pendrive Kingston 64GB USB 3.2",
    "Travesseiro Memória Viscoelástico Nasa",
    "Smartphone Samsung Galaxy A55 256GB 8GB RAM",
    "Celular Motorola Moto G85 5G 256GB Processador Snapdragon",
    "Tablet Samsung Galaxy Tab A9 64GB",
    "Smart TV LG 55 4K Processador α7 Ger8",
    # notebook e PC gamer passam normal (decisão do dono)
    "Notebook Gamer Acer Nitro V15 RTX 4050 i5-13420H 8GB",
    "Notebook Lenovo IdeaPad Slim 3 Ryzen 7 8GB 256GB SSD",
    "Lenovo IdeaPad Slim 3 Ryzen 5 7520U 8GB 512GB",
    "Notebook Asus TUF Gaming F16 RTX 3050 144Hz",
    "Dell G15 RTX 4060 i7 16GB 512GB 165Hz",
    "PC Gamer Completo Ryzen 5 5600 RX 7600 16GB SSD 1TB",
    "Computador Gamer Intel Core i5 RTX 3060",
    "CPU Gamer Completa i7 16GB SSD 480GB",
    "Mini PC Intel N100 16GB 512GB",
    # periférico gamer e acessório de PC
    "Kit Teclado e Mouse Gamer Redragon",
    "Headset Gamer HyperX Cloud Stinger 2",
    "Cadeira Gamer ThunderX3 TGC12",
    "Mouse Gamer Logitech G203",
    "Controle Xbox Series sem Fio",
    "Placa de Som Creative Sound Blaster",
    "Placa de Rede Wi-Fi PCIe TP-Link",
    "Placa de Captura Elgato HD60 X",
    "Cabo Extensor PCIe para Placa de Vídeo",
    "Pasta Térmica Arctic MX-4 4g",
    "Tela para gabinete Turzx 5.2 Polegadas Ips",
    "Sony Cyber-shot RX100 VII",
    "Cupom KaBuM em Placas de Vídeo selecionadas - 10% OFF",
    "Ar Condicionado Split 12000 BTUs Inverter",
    "Air Fryer Mondial 4L",
]

# Vigiados escritos de outro jeito.
SEGURA = [
    ("Placa de Vídeo RTX 5060 Ti 16GB Gigabyte", "placa_de_video"),
    ("Gigabyte GeForce RTX 5070 Windforce OC 12G", "placa_de_video"),
    ("ASUS Dual Radeon RX 7600 8GB GDDR6", "placa_de_video"),
    ("Intel Arc B580 12GB GDDR6", "placa_de_video"),
    ("PLACA DE VIDEO PNY RTX 5050 8GB", "placa_de_video"),
    ("Voltando! Placa de Vídeo MSI RTX 5060 8G", "placa_de_video"),
    ("Corsair RM850e 850W 80 Plus Gold", "fonte"),
    ("Fonte ATX 600W Real Bivolt", "fonte"),
    ("Fonte Corsair CX650 650W 80 Plus Bronze", "fonte"),
    ("Fonte XPG Core Reactor II 850W ATX 3.1 12V-2x6", "fonte"),
    ("Cooler Master Hyper 212 Black Edition", "cooler"),
    ("Water Cooler Corsair H100i 240mm", "cooler"),
    ("Air Cooler DeepCool AK400", "cooler"),
    ("Kit 3 Fans ARGB 120mm", "cooler"),
    ("Ventoinha Corsair 140mm", "cooler"),
    ("Monitor Gamer LG UltraGear 27 180Hz", "monitor"),
    ("Monitor Samsung Odyssey G5 27 QHD", "monitor"),
    ("Monitor AOC 24G2 144Hz IPS", "monitor"),
    ("Monitor Dell Alienware AW2725DF 360Hz", "monitor"),
    ("Monitor Asus TUF VG249Q1A", "monitor"),
    ("Monitor Philips 27 0,5ms Gaming", "monitor"),
    ("Samsung Odyssey G5 2.7 Qhd 180 Hz 0,03 ms G-sync Freesync", "monitor"),
    # todo monitor de computador (decisão do Léo, 17/12/2026): os comuns que
    # antes passavam e os REAIS que passaram no @fullpromotion de 17/11 a 17/12
    ('Monitor LG 24MR400 24" IPS Full HD 100Hz FreeSync', "monitor"),
    ("Monitor Dell 27 P2725H Full HD 100Hz IPS", "monitor"),
    ("Monitor Samsung ViewFinity S6 27 QHD 100Hz", "monitor"),
    ("Monitor Samsung 32 UHD 60Hz FreeSync Game Mode", "monitor"),
    ("Monitor Philips 23,8 75Hz Full HD VGA HDMI", "monitor"),
    ("Monitor Portátil 15.6 Full HD USB-C", "monitor"),
    ("Smart Monitor Samsung M5 32 Full HD Tizen", "monitor"),
    ("Monitor AOC 24B30HM2 100Hz 1ms", "monitor"),
    ("🔥 Monitor Samsung ViewFinity S5 34” Uwqhd Va Ls34c500galmzd 100Hz 5(Gtg) Hdmi", "monitor"),
    ("🔥 Monitor Tcl 24 Mini Led 24g54 Fhd 100hz branco", "monitor"),
    ('🔥 Monitor Lg UltraWide - Tela Ips de 29", 21:9, Hdr10, sRGB 99%, 100Hz, Preto- 29Wq500b',
     "monitor"),
    ('🔥 Monitor Aoc 27" 4K Uhd Ips 125% sRGB 97% Dci-P3 Alto-falantes U27b3a', "monitor"),
    ('🔥 Monitor AOC 21" 22B30HM23 FHD, 120Hz, 1MS, Preto', "monitor"),
    ('🔥 Monitor Tcl 25G64 25" Full Hd Preto', "monitor"),
    ("🔥 Monitor Lg 32 MyView Smart 32Sr50f-W com Tela Ips, Full Hd, WebOs", "monitor"),
    ('🔥 Arzopa Z1c Cinza-Monitor Portátil Com Suporte 100 % sRGB De 16.1 ", 1080P Fhd',
     "monitor"),
    ("🔥 Bettdow Monitor De Tela Dupla De 15.4 Polegadas Dobrável 315 Graus Portátil", "monitor"),
    # suporte de HARDWARE (decisão do Léo, 17/12/2026): os 3 que eram
    # "parecidos que passam" e REAIS do canal
    ("Suporte Articulado para Monitor 17 a 32 Pistão a Gás", "monitor"),
    ("Braço Articulado para 2 Monitores Gamer", "monitor"),
    ("Suporte para Placa de Vídeo ARGB", "placa_de_video"),
    ("🔥 Suporte De Mesa Monitor North Bayou F80-xv Ajuste Gás Cinza", "monitor"),
    ("🔥 Suporte Ajustável Vertical para Gpu Placa de Vídeo Anti Sag Universal para "
     "Gabinete Pc Gamer", "placa_de_video"),
    ("🔥 Suporte para gabinete modelo sc-20bk preto c3 tech", "gabinete"),
    # water cooler e kit ARGB com o tamanho em "L" (antes: lidos como litros)
    ("🔥 Water Cooler Cooler Master MasterLiquid 360L Core, Argb, 360mm, Branco", "cooler"),
    ("🔥 Kit 3 Cooler + Controladora Argb 120mm Pcyes Sangue Frio 3 L Led Rgb", "cooler"),
    ("Processador AMD Ryzen 5 5600", "processador"),
    ("AMD Ryzen 7 5700X3D", "processador"),
    ("Intel Core i5-12400F", "processador"),
    ("Kit Upgrade Ryzen 5 5600 + B550M + 16GB", "processador"),
    ("Placa-Mãe ASUS TUF Gaming B550M-Plus", "placa_mae"),
    ("Gigabyte B650M Aorus Elite AX AM5 DDR5", "placa_mae"),
    ("Memória RAM Kingston Fury Beast 16GB DDR4 3200MHz", "memoria"),
    ("Kingston Fury Beast 16GB DDR5 5600MHz", "memoria"),
    ("Memória RAM para Notebook 8GB DDR4 SODIMM", "memoria"),
    ("SSD Kingston NV3 1TB NVMe M.2", "ssd"),
    ("WD Black SN850X 1TB NVMe", "ssd"),
    ("SSD 1TB para PS5 NVMe Gen4 com dissipador", "ssd"),
    ("Gabinete Gamer Mancer Goblin Mid Tower", "gabinete"),
    ("➡️ Gabinete Gamer Rise Mode Glass 06x", "gabinete"),
    ("🔥 Fonte Gamer Rise Mode Zeus, 500W, PFC Ativo", "fonte"),
]


def test_03_parecidos_passam(r):
    pegos = [(t, categoria(t)) for t in PASSAM if categoria(t)]
    r.check(pegos == [], "03.parecidos_nao_sao_vigiados", "\n".join(map(str, pegos)))
    r.check(len(PASSAM) >= 80, "03.tamanho", str(len(PASSAM)))


def test_04_vigiados_de_outro_jeito(r):
    errados = [(t, esp, categoria(t)) for t, esp in SEGURA if categoria(t) != esp]
    r.check(errados == [], "04.vigiados", "\n".join(map(str, errados)))
    r.check({esp for _, esp in SEGURA} == cc.CATEGORIAS, "04.cobre_as_nove")


def test_05_qual_linha_e_o_titulo(r):
    r.check(categoria("40% OFF AMAZON APROVEITAA\n➡️ Monitor Gamer AOC AGON G42 27\" "
                      "200Hz") == "monitor", "05.cabecalho_e_produto_embaixo")
    r.check(categoria("-Ainda ativo, bom preço em 12x sem juros\n🔥 Processador Amd Am4 "
                      "Ryzen 7 5700x Novo") == "processador", "05.aviso_e_produto_embaixo")
    r.check(categoria("WD-40 Fórmula Original\n\nR$ 29\n-Anúncio\n\nhttps://x.y/z\n\n"
                      "Placa de vídeo RTX 5060") == "", "05.so_as_tres_primeiras_linhas")
    r.check(categoria("WD-40 Fórmula Original\n\nR$ 29\n\nhttps://x.y/z\n\nPlaca de "
                      "vídeo RTX 5060") == "placa_de_video", "05.link_nao_conta_como_linha")
    r.check(categoria("https://link.amazon/B0x\nPlaca de Vídeo RTX 5060") == "placa_de_video",
            "05.linha_so_de_link_e_pulada")
    r.check(categoria("Cupons Kabum a ativar\nPlacas-Mãe Selecionadas - 10% OFF") == "",
            "05.cupom_na_primeira_linha")
    r.check(categoria("") == "" and categoria(None) == "" and titulo(None) == "",
            "05.vazio_e_none")
    r.check(titulo("Bom preço!\nMonitor Gamer LG 27 180Hz\nR$ 899")
            == "Monitor Gamer LG 27 180Hz", "05.titulo_devolvido")


def test_06_o_primeiro_substantivo_decide(r):
    casos = [
        ("Gabinete Gamer Hayom, Sem Fonte, Com 3 Fans", "gabinete"),
        ("Processador Ryzen 7 5700x (Sem Caixa ou Cooler)", "processador"),
        ("Placa de Vídeo RTX 3060 Dual Fan", "placa_de_video"),
        ("750w Fonte Cooler Master Mwe Gold 750 V3", "fonte"),
        ("Placa-Mãe B550M + Processador Ryzen 5 + Water Cooler", "placa_mae"),
        ("Notebook Gamer com Placa de Vídeo RTX 4050", ""),
        ("Suporte de Monitor Gamer 144Hz", "monitor"),        # suporte de hardware
        ("Câmera de segurança Wi-Fi, visão noturna, monitor", ""),
    ]
    errados = [(t, e, categoria(t)) for t, e in casos if categoria(t) != e]
    r.check(errados == [], "06.substantivo", str(errados))


# Posts REAIS (texto da prévia pública, canal/id) para a forma do post.
LISTA_SAMUEL = ("🔥 Placas Mães B550M AM4 em Oferta\n\n🎟 Resgate cupom do anúncio\n\n"
                "🔹Gigabyte Aorus Elite - R$ 556\nℹ️ Selecione a loja Oficial Gigabyte\n"
                "https://meli.la/1BRngkh\n\n🔹 Asus Tuf Gaming Plus - R$ 588\n"
                "ℹ️ Selecione a loja INPOWER\nhttps://meli.la/1KN1RGJ")          # Samuel 124289
LISTA_NERD = ("➡️ Placa Mãe Asus Tuf Gaming B550m-plus Ddr4 AMD Am4 mATX RGB\n\n✅ R$ 599 😱😱\n"
              "🏷 Cupom: Do anuncio\n\n🛒 https://meli.la/1CbFEi8\n\n➡️ Placa Mae Gigabyte "
              "B550m Aorus Elite Am4 Ddr4 Hdmi M-atx Cor Preto\n\n✅ R$ 556 😱😱\n"
              "🏷 Cupom: Do anuncio\n\n🛒 https://meli.la/2x")                  # Nerd 148143
VARIANTE = ("Monitor Gamer Philips Evnia 23.8\" 144Hz 0, 5Ms 24M2n3200nf\n\nR$ 449\n\n"
            "https://link.amazon/B036bVJ0o\n\n-27\" por R$ 539\nhttps://link.amazon/B0auAuV0x"
            "\n\n-Anúncio")                                                     # Promotom 112298
DOIS_ANUNCIOS = ("Water Cooler Kalkan Aura Com Tela Lcd 360mm Argb Intel Amd\n\nR$ 299\n"
                 "-CUPOM: MELIPROMO3111\n\n1 https://meli.la/1GFJVtN\n2 https://meli.la/1YWGhpw"
                 "\n\n-Anúncio")                                                # Promotom 112558
SHOPEE = ("Amd Ryzen 5 5500x3D Processador, 4.0GHz Max Turbo, Cache 96Mb, Am4\n\nR$ 1250\n"
          "-Resgate todos os cupons desta página:\nhttps://s.shopee.com.br/AAIQJdjRvF\n\n"
          "-Link produto:\nhttps://s.shopee.com.br/9fM9iip\n\n-Anúncio")       # Fumotom 44636
PIX = ("Redragon Water Cooler GamerStorm LE240 RD 240mm ARGB\n\nR$ 153 - PIX\n"
       "-CUPOM: DOMINGO40OF ou resgate cupom do anúncio\n\nhttps://link.amazon/B0emOVS43")


def test_08_produtos_distintos_com_preco(r):
    """LISTA = produtos DISTINTOS, cada um com preço próprio. Variante de
    tamanho/capacidade/medida/cor/quantidade, sufixo de modelo já citado e
    outro vendedor do mesmo produto não contam como outro produto."""
    casos = [
        # reais
        ("lista Samuel 124289 (Gigabyte × Asus)", LISTA_SAMUEL, 2),
        ("lista Nerd 148143 (2 placas-mãe)", LISTA_NERD, 2),
        ("variante Promotom 112298 (23,8\" + 27\")", VARIANTE, 1),
        ("Promotom 112558 (dois anúncios)", DOIS_ANUNCIOS, 1),
        ("Fumotom 44636 (Resgate cupons + Link produto)", SHOPEE, 1),
        ("Promotom (preço só no Pix)", PIX, 0),
        ("Kalkan 360 + 240mm (Promotom 112453)",
         "Water Cooler Kalkan Aura 360mm\n\nR$ 299\n1 https://a\n2 https://b\n\n"
         "-240mm = R$ 237\nhttps://c", 1),
        ("Ryzen 7600 + 7600X (Promotom 112123)",
         "Processador Amd Ryzen 5 7600, Am5\n\nR$ 781\nhttps://a\n\n-7600X = R$ 821\nhttps://b", 1),
        ("Ventus NX + NX Reverse (Fumotom 42811)",
         "Kit Ventoinha Pichau Ventus NX, ARGB, 3x120mm, Branco\n\nR$ 59\nhttps://a\n\n"
         "-Kit Ventoinha Pichau Ventus NX Reverse = R$ 60\nhttps://b", 1),
        ("2 monitores Nerd 148144",
         "➡️ Monitor Gamer AOC AGON G50 27\" 144Hz 0,5ms IPS HDR10 27G50F\n\n✅ R$ 611 😱😱\n"
         "🏷 Cupom: Do anuncio\n\n🛒 https://a\n\n➡️ Monitor Gamer Phillips 24 Evnia Ips 144hz "
         "Wide Fullhd Preto\n\n✅ R$ 476 😱😱\n🏷 Cupom: Do anuncio\n\n🛒 https://b", 2),
        # variantes simples (cor / armazenamento / medida / vendedor / quantidade)
        ("SSD 1TB + 2TB", "SSD Kingston NV3 1TB NVMe\n\nR$ 399\nhttps://a\n\n-2TB = R$ 699\nhttps://b", 1),
        ("memória 8GB + 16GB", "Memória RAM Kingston Fury DDR4 8GB\nR$ 99\nhttps://a\n-16GB = R$ 179", 1),
        ("cor preto + branco", "Mouse Logitech G203 Preto - R$ 99\nhttps://a\n"
                               "Mouse Logitech G203 Branco - R$ 109\nhttps://b", 1),
        ("fonte 750W + 850W", "Fonte XPG Kyber 750W 80 Plus Gold\n\nR$ 399\nhttps://a\n-850W = R$ 499", 1),
        ("loja oficial + outro vendedor", "Water Cooler Kalkan 360mm\n\n-Loja oficial = R$ 299\n"
                                          "https://a\n-Outro vendedor = R$ 289\nhttps://b", 1),
        ("kit 3 fans + kit 5 fans", "Kit 3 Fans ARGB 120mm - R$ 59\nhttps://a\n"
                                    "Kit 5 Fans ARGB 120mm - R$ 89\nhttps://b", 1),
        ("RTX 5060 + 5060 Ti", "Placa de Vídeo Gigabyte RTX 5060 Windforce\nR$ 2299\nhttps://a\n"
                               "-5060 Ti = R$ 2799\nhttps://b", 1),
        # produtos distintos de verdade
        ("RTX 5060 Gigabyte + MSI", "Placa de Vídeo RTX 5060 Gigabyte - R$ 2299\nhttps://a\n"
                                    "Placa de Vídeo RTX 5060 MSI - R$ 2399\nhttps://b", 2),
        ("Ryzen 5 5600 + Ryzen 7 5700X", "Processador Ryzen 5 5600 - R$ 699\nhttps://a\n"
                                         "Processador Ryzen 7 5700X - R$ 899\nhttps://b", 2),
        # não são item
        ("JBL sem juros", "Jbl, Caixa de Som, PartyBox Encore Essential 2 Mic\n\nR$ 1289 - Sem Juros", 0),
        ("cupom", "Cupom Shopee\n\nR$ 50 OFF em R$ 249: ENORME50\n\n-Resgate aqui:", 0),
        ("parcela + Pix", "Placa X\n\nR$ 1.299 em 10x\nR$ 1.199 no Pix", 0),
        ("De/Por numa linha", "Monitor Gamer LG 27\n✅ De R$ 1.299 por R$ 899\nhttps://a", 1),
    ]
    errados = [(nome, e, cc.produtos_com_preco(t)) for nome, t, e in casos
               if cc.produtos_com_preco(t) != e]
    r.check(errados == [], "08.produtos_distintos", "\n".join(map(str, errados)))


def test_09_regiao_do_titulo(r):
    r.check(cc.regiao_titulo("-Ainda ativo, bom preço em 12x sem juros\n🔥 Monitor Gamer AOC "
                             "AGON G42 27\"\n\nR$ 599")
            == "-Ainda ativo, bom preço em 12x sem juros\n🔥 Monitor Gamer AOC AGON G42 27\"",
            "09.cabecalho_faz_parte")
    r.check(cc.regiao_titulo("Placa de Vídeo RTX 5060\n\nR$ 2299\n-Ainda ativo")
            == "Placa de Vídeo RTX 5060", "09.corpo_nao_faz_parte")
    r.check(cc.regiao_titulo("WD-40 300ml\nR$ 29") == "" and cc.regiao_titulo(None) == "",
            "09.sem_produto")


# ══════════════════════════════════════════════════════════════════
# Decisão do Léo, 17/12/2026 — todo monitor de computador; suporte de
# hardware. Títulos REAIS do @fullpromotion (03/11 → 17/12) e de toda marca.
# ══════════════════════════════════════════════════════════════════
MONITORES = [
    # comum (escritório/casa), de toda marca
    "🔥 Monitor Samsung ViewFinity S5 34” Uwqhd Va Ls34c500galmzd 100Hz 5(Gtg) Hdmi",
    '🔥 Monitor Lg UltraWide - Tela Ips de 29", 21:9, Hdr10, sRGB 99%, 100Hz, Preto- 29Wq500b',
    "🔥 Monitor Lg UltraFine 27\" 4K Uhd Ips - 27U711b",
    "🔥 Monitor Lg Fhd Home & Office 22U403a-B 22”, 1ms (Mbr), 120Hz (O/C), Modo leitura",
    '🔥 Monitor Aoc 27" 4K Uhd Ips 125% sRGB 97% Dci-P3 Alto-falantes U27b3a',
    '🔥 Monitor AOC 21" 22B30HM23 FHD, 120Hz, 1MS, Preto',
    '🔥 Monitor Acer 21,4" 100Hz Mk221q Bi Led/Va Full Hd 1ms Hdmi Vga Vesa',
    '🔥 Monitor Acer 23,8" Full HD 120Hz EK241Y Gbi IPS UM.QE1AA.G01',
    "🔥 Monitor para Desenvolvedores e Programadores BenQ GW2785TC FHD IPS 27 polegadas",
    "🔥 Monitor Gigabyte Gs24f14 23.8 Pol Full",
    '🔥 Monitor Alltek 21.5" 100Hz Atk-215 Hd Painel Va',
    "🔥 Monitor Fmaxx 19'' Led Com Hdmi Vga Vesa cor Preto Mq19v",
    '🔥 Monitor ViewPro 23.6" Full Hd Led com Hdmi Preto',
    "🔥 Monitor Tcl 24 Mini Led 24g54 Fhd 100hz branco",
    '🔥 Monitor Tcl 25G64 25" Full Hd Preto',
    '🔥 Monitor Samsung Uj59 32" Uhd Tela Plana Painel Va 60Hz 4ms Hdmi FreeSync Game Mode',
    "Monitor Dell 24 SE2425H Full HD 75Hz VA",
    "Monitor Philips 221V8 21,5 Full HD 75Hz",
    "Monitor Lenovo ThinkVision S24i-30 23,8 IPS 100Hz",
    "Monitor HP V24i G5 23,8 IPS Full HD",
    "Monitor ViewSonic VA2432-H 24 IPS 100Hz",
    "Monitor Xiaomi Mi Desktop Monitor 27 IPS 75Hz",
    "Monitor Positivo 21,5 Full HD HDMI",
    # smart monitor
    "🔥 Monitor Lg 32 MyView Smart 32Sr50f-W com Tela Ips, Full Hd, WebOs",
    "Smart Monitor Samsung M7 32 4K Tizen",
    # portátil
    '🔥 Arzopa Z1c Cinza-Monitor Portátil Com Suporte 100 % sRGB De 16.1 ", 1080P Fhd',
    "🔥 Bettdow Monitor De Tela Dupla De 15.4 Polegadas Dobrável 315 Graus Portátil",
    '🔥 Monitor Portátil Aoc 15.6" Fhd Ips Usb-C Capa Magnética Alto-falantes 16T20e2',
    '🔥 Monitor Portátil Acer 15.6" com Tela Full HD IPS Conexão USB Type-C',
    "🔥 Monitor Portatil 15,6pol Ips, full hd Ioway",
    "Monitor Portátil Zsus 2K de 14 Polegadas (2160×1440) 60Hz Para Laptop",
    "🔥 ANTUVI Monitor Portátil 15.6'', 1080P, MINI Segunda de Notebook Extensor De Tela",
    # gamer
    "🔥 Monitor Gamer LG UltraGear 27\" FHD 144Hz IPS - 27G411B-B (1ms)",
    "🔥 Samsung Odyssey G5 2.7 Qhd 180 Hz 0,03 ms G-sync Freesync",
    '🔥 Monitor Gamer AOC AGON G50 24" 144Hz 0,5ms IPS HDR10 G-SYNC 24G50F',
    "🔥 Monitor Gamer Asus TUF Gaming Series 5 VG249QM5F, 23,8 Pol, Full HD, 260Hz",
    "🔥 Monitor Gamer Asus ROG Strix 27, QHD, 220Hz, 0.3ms",
    "🔥 Monitor Gamer Acer Nitro 23.8 Kg243y P1 Fhd Led 144hz 1ms",
    '🔥 Monitor Gamer Alienware 25" Full Hd (1920 x 1080) 320Hz Fast Ips 0,5ms',
    "🔥 Monitor Gamer Philips Evnia 27'' Ips 144Hz 0.5ms Fhd27m2n3200nf Preto",
    '🔥 Rise Mode Monitor Gamer Curvo 32" Full Hd 165Hz Va DisplayPort/Hdmi, Preto',
    "🔥 Monitor Gamer TCL 24G54 24\" Full HD Branco Bivolt",
    "Monitor Gamer MSI MAG 275QF 27 WQHD 180Hz Rapid IPS",
    "Monitor Gamer Redragon Ruby 23,8 165Hz",
    "Monitor Gamer Pichau Centauri 24 165Hz",
    "Monitor Gamer KBM! Gaming MG800 34 Quad HD VA Ultrawide 180hz",
    "Monitor Gamer Husky Storm 27 165Hz",
    # prefixo da fonte
    "Voltando! Monitor LG 24MR400 24 IPS Full HD 100Hz",
    "➡️ Monitor Samsung Essential S3 24 FHD 100Hz",
]


def test_10_todo_monitor_de_computador(r):
    errados = [(t, categoria(t)) for t in MONITORES if categoria(t) != "monitor"]
    r.check(errados == [], "10.todo_monitor_e_vigiado", "\n".join(map(str, errados)))
    r.check(len(MONITORES) >= 45, "10.tamanho", str(len(MONITORES)))


NAO_E_TELA = [
    # saúde, energia, áudio, fone — a lista de antes
    "Monitor de Pressão Arterial de Braço Omron HEM-7156",
    "Monitor Cardíaco Polar H10",
    "Monitor de Frequência Cardíaca Garmin HRM-Dual",
    "Monitor de Glicose FreeStyle Libre 2",
    "Monitor de Energia Smart Wi-Fi Tuya",
    "Monitor de Áudio Edifier MR4 Par",
    "Monitores De Áudio Ativo Edifier R980t 24w Rms Home Studio Rca Cor Preto",
    "Monitor de Referência Yamaha HS5",
    "Monitor de Estúdio Behringer Truth B2030A",
    "Fone In-Ear Monitor KZ ZSN Pro",
    "Monitor de Sono Withings",
    "Monitor de Temperatura e Umidade Xiaomi",
    "Monitor de Qualidade do Ar CO2",
    "Monitor de Pneus TPMS Solar",
    "Monitor de Ré para Carro 4.3",
    # bebê / infantil / para criança — em qualquer ponto do título
    "Monitor de Bebê com Câmera Wi-Fi Visão Noturna",
    "Monitor Bebê 5 Polegadas com Câmera",
    "Monitor de Vídeo para Bebê 4.3 Polegadas",
    "Monitor Infantil com Câmera e Áudio Bidirecional",
    "Monitor para Criança com Câmera e Canções de Ninar",
    "Monitor Kids com Câmera Wi-Fi",
    "Baby Monitor Câmera 1080p Visão Noturna",
    "Monitor de Berço com Sensor de Respiração",
    "Monitor Recém-Nascido com Câmera",
    "Babá Eletrônica com Monitor de Vídeo 4.3",
    "Babá Eletrônica Monitor 2.4 Sem Fio Zoom Baby On Maxi Baby",
    # relógio vendido como "monitor" (de atividade) — real, 11/11/2026
    "Monitor Garmin Vivoactive 6 Verde 42 mm",
    "Monitor de Atividade Smartwatch Xiaomi Band 9",
]
# A palavra de criança NÃO solta tela de PC: com a prova no título, segue vigiado.
TELA_COM_PALAVRA_DE_CRIANCA = [
    "Monitor LG 24 IPS 75Hz HDMI ideal para crianças estudarem",
    "Monitor Gamer Infantil RGB 24 165Hz",
    "Monitor AOC 27 Full HD HDMI VESA Modo Kids",
    "Monitor Samsung 24 FreeSync para Home Office e Crianças",
    "Monitor Portátil 15.6 HDMI USB-C para Bebê Assistir Desenho",
]


def test_11_excecoes_de_monitor(r):
    pegos = [(t, categoria(t)) for t in NAO_E_TELA if categoria(t)]
    r.check(pegos == [], "11.nao_e_tela_passa", "\n".join(map(str, pegos)))
    soltos = [t for t in TELA_COM_PALAVRA_DE_CRIANCA if categoria(t) != "monitor"]
    r.check(soltos == [], "11.palavra_de_crianca_nao_solta_tela_de_pc", "\n".join(soltos))


SUPORTES_DE_HARDWARE = [
    ("🔥 ELG Suporte Articulado para Monitor 17 a 35 Polegadas Pistão a Gás Branco", "monitor"),
    ("🔥 ELG Suporte Articulado de Parede para Monitor e TV 17 a 35 Polegadas", "monitor"),
    ("🔥 Suporte Mesa Articulado Rm-il-02-w Para 2 Monitores 15 A 34", "monitor"),
    ("🔥 Suporte P/ 2 Monitor Tv Aço Mesa Articulad Vesa Ajuste", "monitor"),
    ("🔥 Suporte Articulado Para Dois Monitores Zinnia Nimbo 210, 13 Pol. a 32 Pol", "monitor"),
    ("🔥 Suporte Articulado Para Monitor Zinnia Rust 200, 17 Pol a 32 Pol, Preto", "monitor"),
    ("🔥 Suporte de Monitor Elements Aice Branco - Duo", "monitor"),
    ("🔥 Braço Monitor Articulado Elements Axion", "monitor"),
    ('🔥 Suporte de Mesa Articulado para 2 Monitores de 17" a 32" FlexiSpot F5D', "monitor"),
    ('🔥 Suporte de Mesa Articulado para 3 Monitores de 17" a 27" Ergofirst', "monitor"),
    ("Suporte Monitor， Braço Articulado Monitor", "monitor"),
    ("🔥 Suporte Ajustável Vertical para Gpu Placa de Vídeo Anti Sag Universal para Gabinete "
     "Pc Gamer", "placa_de_video"),
    ("Suporte para Gpu Rise Mode, Argb, 500mm, Aura V2, Branco - Rm-Spvg-02-Argb-W",
     "placa_de_video"),
    ("🔥 Suporte para gabinete modelo sc-20bk preto c3 tech", "gabinete"),
    # monitor portátil vendido como "extensor de tela" (real, 12/12/2026)
    ('🔥 Novante Extensor de Tela Duplo para Notebook 14" 2 Telas Fhd 1080P Ips Monitor '
     "Portátil Usb‑C", "monitor"),
    ("Extensor de Tela para Notebook 15.6 Triplo Full HD", "monitor"),
]
SUPORTES_QUE_PASSAM = [
    "🔥 ELG Suporte para Notebook 10 a 17,3 Polegadas Dobrável 10 Alturas Branco",
    "🔥 Suporte para Notebook OCTOO LiteStand Note, Dobrável, Portátil",
    "🔥 Suporte de Laptop SAIJI (rosa)",
    "Suporte para Notebook e Monitor Ajustável",
    '🔥 SUPORTE DE TV MI-4280-PR DE 42"A 80"',
    '🔥 Elg, N01v4, Suporte Fixo de Parede para TVs de 32" a 77"',
    "🔥 Suporte de Mesa para Fone Headset Controle Gamer Universal Elegante Minimalista",
    "🔥 Suporte Gamer de Mesa Mdf para 2 Controles e Headset Organizador Setup",
    "🔥 Suporte Articulado NZXT Boom Arm para Microfone Gamer Capsule - AP-BOOMA-B1",
    "🔥 OnStage Suporte para microfone de mesa DS7100B no palco, preto",
    "🔥 Cadeira de Escritório Suporte Lombar Ergonômico Malha Respirável Mesh",
    "🔥 Suporte Magnético MagSafe | Uso em carro, escritório, cozinha",
    "🔥 Suporte de Utensílios de Cozinha, Organizador de Parede em Alumínio",
    "🔥 Vonder Suporte para Desempenadeira de Massa Corrida",
    "Suporte para Gabinete de Banheiro com Cuba",
    "Suporte para Monitor de Pressão Arterial",
    "🔥 Base de Carregamento PlayStation DualSense para 2 Controles – Branco",
    # "extensor de tela" de CELULAR é lupa; extensor de cabo é cabo
    "Extensor de Tela para Celular 12 Polegadas 3D",
    "Extensor de Tela 3D para Smartphone com Suporte",
    "Extensor de Tela Lupa 3D Celular 14 Polegadas",
    "Ampliador de Tela para Celular 12 Polegadas",
    "Cabo Extensor HDMI 2.0 5 Metros",
]


def test_12_suporte_de_hardware(r):
    errados = [(t, e, categoria(t)) for t, e in SUPORTES_DE_HARDWARE if categoria(t) != e]
    r.check(errados == [], "12.suporte_de_hardware_vigiado", "\n".join(map(str, errados)))
    pegos = [(t, categoria(t)) for t in SUPORTES_QUE_PASSAM if categoria(t)]
    r.check(pegos == [], "12.suporte_que_nao_e_de_hardware_passa", "\n".join(map(str, pegos)))


NOTEBOOKS = [
    "Notebook Samsung Galaxy Book4 15.6 Tela Full HD i5 8GB SSD 512GB",
    "Notebook Gamer Acer Nitro V15 RTX 4050 144Hz Tela IPS",
    "Notebook Asus Vivobook 15 Tela 15.6 OLED Monitor-grade Color",
    "Notebook Lenovo LOQ 15 RTX 3050 Ryzen 7 165Hz",
    "Notebook Dell Inspiron 15 i7 16GB 1TB SSD Tela Touch",
    "🔥 Notebook Positivo Vision P15M AMD Ryzen 3 3200U 8GB RAM 128GB SSD",
    "🔥 Base refrigerada para Notebook Cooler Master Notepal L1 Usb Preta",
    "Cooler para Notebook Base com 5 Fans RGB",
    "Suporte para Notebook com Cooler e 2 Fans",
]


def test_13_notebook_passa(r):
    pegos = [(t, categoria(t)) for t in NOTEBOOKS if categoria(t)]
    r.check(pegos == [], "13.notebook_preservado", "\n".join(map(str, pegos)))


FANS_E_COOLERS = [
    ("🔥 Kit Ventoinha Pichau Ventus Nx, Argb, 3x120mm, Branco", "cooler"),
    ("🔥 Kit 3 Fans Reverse Geometric Future Squama 2503R-14W", "cooler"),
    ("🔥 Kit Ventoinhas Tgt Striker, Rainbow, 5x120mm, Tgt-Stk5-Blrbw", "cooler"),
    ("🔥 Kit Fan Magnético Reverse 3 Em 1 Obsid Unifan Argb 120mm Preto", "cooler"),
    ("🔥 Ventoinha Rise Mode Galaxy Motherboard, 120mm, ARGB, Preto", "cooler"),
    ("🔥 Water Cooler Cooler Master MasterLiquid 360L Core, Argb, 360mm, Branco", "cooler"),
    ("🔥 Water Cooler Masterliquid 360L Core Argb 36Cm White Edition Mlw-D36m-A18pz-Rw", "cooler"),
    ("🔥 Kit 3 Cooler + Controladora Argb 120mm Pcyes Sangue Frio 3 L Led Rgb", "cooler"),
    ("🔥 Air Cooler GamerStorm X Redragon Ak400 Rd Preto 4 Heatpipes Fan 120 mm", "cooler"),
    ("🔥 Siskiyou Sports NFL Fan Bead Bracelet", ""),
    ("🔥 Bateria De Motos Moura Honda Biz Cg Titan Fan Bros Xre 125 150 160", ""),
    ("Pulseira de Torcedor NBA Fan", ""),
    ("Cooler Coleman 48 qt Azul", ""),
    ("Caixa Térmica Cooler 24 Litros com Alça", ""),
    ("Cooler 12L Térmico com Alça USB", ""),
]


def test_14_fan_e_cooler(r):
    errados = [(t, e, categoria(t)) for t, e in FANS_E_COOLERS if categoria(t) != e]
    r.check(errados == [], "14.fan_e_cooler", "\n".join(map(str, errados)))


_MONITOR_CANAL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dados",
                              "curadoria_monitor_canal.tsv")


def test_15_auditoria_de_monitor_no_canal_real(r):
    linhas = []
    with open(_MONITOR_CANAL, encoding="utf-8") as f:
        for linha in f:
            linha = linha.rstrip("\n")
            if linha and not linha.startswith("#"):
                linhas.append(linha.split("\t"))
    errados = [(o, esp, categoria(t), t) for esp, o, t in linhas if categoria(t) != esp]
    r.check(errados == [], "15.cada_titulo_do_canal", "\n".join(map(str, errados[:20])))
    cont = collections.Counter(esp or "-" for esp, _, _ in linhas)
    r.check(cont == {"monitor": 170, "-": 304, "gabinete": 1, "placa_de_video": 1},
            "15.contagem", str(dict(cont)))
    # Monitor SEM a palavra "monitor": só pelas linhas nomeadas (Odyssey…) —
    # nenhum outro título com sinal de tela é monitor no canal real.
    sem = [t for esp, _, t in linhas
           if esp == "monitor" and "monitor" not in cc._normalizar(t)
           and "extensor de tela" not in cc._normalizar(t)]
    r.check(len(sem) == 6 and all("odyssey" in cc._normalizar(t) for t in sem),
            "15.sem_a_palavra_so_linha_nomeada", str(sem))


def test_07_modulo_puro(r):
    arvore = ast.parse(ler_fonte("pipeline/curadoria_categoria.py"))
    importados = set()
    for n in ast.walk(arvore):
        if isinstance(n, ast.Import):
            importados.update(a.name.split(".")[0] for a in n.names)
        elif isinstance(n, ast.ImportFrom):
            importados.add((n.module or "").split(".")[0])
    r.check(importados <= {"__future__", "re", "unicodedata", "typing"},
            "07.so_stdlib_pura", str(importados))
    r.check(all(not isinstance(n, (ast.Await, ast.AsyncFunctionDef))
                for n in ast.walk(arvore)), "07.sem_async")


if __name__ == "__main__":
    sys.exit(rodar(globals(), "CURADORIA · categoria vigiada (títulos reais)"))
