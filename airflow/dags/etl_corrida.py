import os, re, datetime, hmac, hashlib, sqlite3
import pandas as pd

ENTRADA = os.environ.get("CORRIDA_ENTRADA", "/opt/airflow/dados/entrada")
SAIDA = os.environ.get("CORRIDA_SAIDA", "/opt/airflow/dados/saida")
KG_POR_KIT = 2

FONTES = {
    2023: dict(arq="01_Lista_de_Inscrições_-_Corrida_Pela_Vida_2023.xlsx", aba="Relatório de Inscritos",
               col=dict(ref="ID", nome="NOME", cpf="CPF", nasc="NASCIMENTO", sexo="SEXO", modal="MODALIDADE",
                        num="NUMERO", equipe="EQUIPE", camiseta="CAMISETA")),
    2024: dict(arq="2_Lista_de_Inscrições_-_Corrida_Pela_Vida_2024.xlsx", aba="Sheet 1",
               col=dict(ref="Reference #", nome="NOME", cpf="CPF", nasc="NASCIMENTO", sexo="SEXO", modal="MODALIDADES",
                        num="NUMERO", equipe="EQUIPE:", camiseta="CAMISETA:")),
    2025: dict(arq="3_Lista_de_Inscrições_-_Corrida_Pela_Vida_2025.xlsx", aba="Sheet 1",
               col=dict(ref="Reference #", nome="NOME", cpf="CPF", nasc="Nascimento", sexo="SEXO", modal="Modalidades",
                        num="Número", equipe="EQUIPE:", camiseta="Camiseta:")),
}

SEXO = {"M": "Masculino", "MASC": "Masculino", "MASCULINO": "Masculino",
        "F": "Feminino", "FEM": "Feminino", "FEMININO": "Feminino"}

FAIXAS = [(1, "Até 17", 0, 17), (2, "18-24", 18, 24), (3, "25-34", 25, 34), (4, "35-44", 35, 44),
          (5, "45-54", 45, 54), (6, "55+", 55, 120), (7, "Não informada", None, None)]


def caminho_db():
    return os.path.join(SAIDA, "corrida_pela_vida.db")


def conectar():
    return sqlite3.connect(caminho_db())


def registrar(con, etapa, ano, verificacao, qtd, obs=""):
    con.execute("INSERT INTO silver_log_qualidade VALUES (?,?,?,?,?)", (etapa, ano, verificacao, int(qtd), obs))


def to_text(v):
    if v is None or (isinstance(v, float) and pd.isna(v)) or v is pd.NaT:
        return None
    if isinstance(v, (pd.Timestamp, datetime.datetime)):
        return v.strftime("%Y-%m-%d")
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return str(v)


def cpf_norm(x):
    if x is None:
        return None
    s = re.sub(r"\D", "", x)
    return s.zfill(11) if s else None


def cpf_valido(c):
    if c is None or len(c) != 11 or len(set(c)) == 1:
        return False
    for n in (9, 10):
        d = sum(int(c[i]) * (n + 1 - i) for i in range(n)) * 10 % 11 % 10
        if d != int(c[n]):
            return False
    return True


def parse_nasc(x):
    if x is None:
        return pd.NaT
    for fmt in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return pd.to_datetime(x, format=fmt)
        except Exception:
            pass
    return pd.NaT


def modal(m):
    if m is None or (isinstance(m, float) and pd.isna(m)):
        return ("Não informada", None, "Corrida", 0)
    u = m.upper()
    pcd = 1 if "PCD" in u else 0
    if "PEDAL" in u and "CORRIDA" in u:
        return ("Corrida 5K + Pedal", 5, "Corrida + Pedal", 0)
    if "PEDAL" in u:
        return ("Pedal 40K", 40, "Pedal", 0)
    km = 7 if "07K" in u else 5
    return (f"Corrida {km}K" + (" PCD" if pcd else " Geral"), km, "Corrida", pcd)


def hid(cpf, nasc):
    salt = os.environ.get("SALT_SEGREDO", "TROQUE-ESTE-SEGREDO").encode()
    msg = f"{cpf}|{nasc.strftime('%Y-%m-%d') if pd.notna(nasc) else ''}".encode()
    return hmac.new(salt, msg, hashlib.sha256).hexdigest()[:16]


def faixa(i):
    if pd.isna(i):
        return 7
    for sk, _, lo, hi in FAIXAS[:-1]:
        if lo <= i <= hi:
            return sk


def verificar_planilhas():
    faltando = [f["arq"] for f in FONTES.values() if not os.path.exists(os.path.join(ENTRADA, f["arq"]))]
    if faltando:
        raise FileNotFoundError(f"Planilhas não encontradas em {ENTRADA}: {faltando}")
    os.makedirs(SAIDA, exist_ok=True)
    return len(FONTES)


def carregar_bronze():
    os.makedirs(SAIDA, exist_ok=True)
    if os.path.exists(caminho_db()):
        os.remove(caminho_db())
    con = conectar()
    con.execute("CREATE TABLE silver_log_qualidade (etapa TEXT, ano_edicao INTEGER, verificacao TEXT, quantidade INTEGER, observacao TEXT)")
    for ano, f in FONTES.items():
        raw = pd.read_excel(os.path.join(ENTRADA, f["arq"]), sheet_name=f["aba"])
        b = pd.DataFrame({"arquivo_origem": f["arq"], "aba_origem": f["aba"], "linha_excel": range(2, len(raw) + 2)})
        for k, c in f["col"].items():
            b[k] = raw[c].map(to_text)
        b.to_sql(f"bronze_inscritos_{ano}", con, index=False)
        registrar(con, "bronze", ano, "Linhas na aba de origem (Bronze)", len(b), f"{f['arq']} / aba '{f['aba']}'")
    con.commit()
    con.close()


def construir_silver():
    con = conectar()
    partes, removidos = [], []
    for ano in FONTES:
        b = pd.read_sql(f"SELECT * FROM bronze_inscritos_{ano}", con)
        s = b[b["nome"].notna()].copy()
        registrar(con, "silver", ano, "Linhas vazias descartadas (vagas numeradas sem inscrito)", len(b) - len(s))
        registrar(con, "silver", ano, "Inscrições com dados preenchidos", len(s))
        s["cpf"] = s["cpf"].map(cpf_norm)
        registrar(con, "silver", ano, "CPF com tamanho inválido (>11 dígitos)", (s["cpf"].str.len() > 11).sum())
        registrar(con, "silver", ano, "CPF com dígito verificador inválido (informativo, não removido)", (~s["cpf"].map(cpf_valido)).sum())
        registrar(con, "silver", ano, "Nascimento em texto dd/mm/aaaa convertido", b["nasc"].dropna().str.contains("/").sum())
        s["nasc"] = s["nasc"].map(parse_nasc)
        s["sexo"] = s["sexo"].str.upper().str.strip().map(SEXO).fillna("Não informado")
        registrar(con, "silver", ano, "Sexo 'Não informado'", (s["sexo"] == "Não informado").sum())
        s["ano_edicao"] = ano
        s["ano_nasc"] = s["nasc"].dt.year
        s["idade"] = ano - s["ano_nasc"]
        inval = s["nasc"].isna() | (s["ano_nasc"] < 1920) | (s["idade"] < 5) | (s["idade"] > 95)
        registrar(con, "silver", ano, "Nascimento ausente ou inválido (idade vira nula)", inval.sum())
        registrar(con, "silver", ano, "Nascimento em 01/01 (possível data padrão)", ((s["nasc"].dt.month == 1) & (s["nasc"].dt.day == 1)).sum())
        s["qualidade_nasc"] = inval.map({True: "invalido_ou_ausente", False: "ok"})
        s.loc[inval, ["idade", "ano_nasc"]] = pd.NA
        registrar(con, "silver", ano, "Menores de 18 anos na corrida", (s["idade"] < 18).sum(), "dado de menores: manter só agregado")
        s["id_anonimo"] = [hid(c, n) for c, n in zip(s["cpf"], s["nasc"])]
        comp = s.duplicated("cpf", keep=False) & ~s.duplicated(["cpf", "nasc"], keep=False)
        s["cpf_compartilhado"] = comp.astype(int)
        registrar(con, "silver", ano, "CPF repetido com pessoas diferentes (mantidos, sinalizados)", comp.sum())
        s["num"] = pd.to_numeric(s["num"], errors="coerce")
        s = s.sort_values("num")
        dup = s.duplicated(["cpf", "nasc"], keep="first")
        conf = s[s.duplicated(["cpf", "nasc"], keep=False)].groupby(["cpf", "nasc"])["sexo"].nunique().gt(1).sum()
        registrar(con, "silver", ano, "Duplicados removidos (mesmo CPF + nascimento na mesma edição)", dup.sum(),
                  f"mantida a 1ª inscrição; {conf} caso(s) com sexo divergente entre as duplicatas")
        for _, r in s[dup].iterrows():
            removidos.append((ano, r["id_anonimo"], int(r["num"]) if pd.notna(r["num"]) else None, "duplicado CPF+nascimento"))
        s = s[~dup].copy()
        s["modalidade"], s["distancia_km"], s["tipo_prova"], s["pcd"] = zip(*s["modal"].map(modal))
        registrar(con, "silver", ano, "Inscritos únicos finais (= kits retirados)", len(s))
        partes.append(s)
    S = pd.concat(partes, ignore_index=True)
    silver = S[["ano_edicao", "num", "id_anonimo", "sexo", "ano_nasc", "idade", "qualidade_nasc",
                "modalidade", "distancia_km", "tipo_prova", "pcd", "cpf_compartilhado"]].rename(
        columns={"num": "numero_inscricao", "ano_nasc": "ano_nascimento", "idade": "idade_na_corrida"})
    silver = silver.sort_values(["ano_edicao", "numero_inscricao"]).reset_index(drop=True)
    silver.to_sql("silver_inscricao", con, index=False)
    pd.DataFrame(removidos, columns=["ano_edicao", "id_anonimo", "numero_inscricao", "motivo"]).to_sql(
        "silver_removidos", con, index=False)
    registrar(con, "silver", 0, "Pessoas distintas em todas as edições", silver["id_anonimo"].nunique())
    con.commit()
    con.close()


def construir_gold():
    con = conectar()
    silver = pd.read_sql("SELECT * FROM silver_inscricao", con)
    silver["idade_na_corrida"] = pd.to_numeric(silver["idade_na_corrida"], errors="coerce")
    ult = silver.sort_values("ano_edicao").groupby("id_anonimo").tail(1)
    conf_sexo = silver.groupby("id_anonimo")["sexo"].nunique().gt(1).sum()
    registrar(con, "gold", 0, "Pessoas com sexo diferente entre edições (usado o da edição mais recente)", conf_sexo)
    dim_part = ult[["id_anonimo", "sexo", "ano_nascimento"]].sort_values("id_anonimo").reset_index(drop=True)
    dim_part.insert(0, "sk_participante", range(1, len(dim_part) + 1))
    dim_ed = pd.DataFrame([(i + 1, "Corrida Pela Vida", a) for i, a in enumerate(sorted(FONTES))],
                          columns=["sk_edicao", "nome_edicao", "ano"])
    dim_fx = pd.DataFrame(FAIXAS, columns=["sk_faixa_etaria", "faixa_etaria", "idade_min", "idade_max"])
    dim_mod = (silver[["modalidade", "distancia_km", "tipo_prova", "pcd"]].drop_duplicates()
               .sort_values(["tipo_prova", "distancia_km", "pcd"]).reset_index(drop=True))
    dim_mod.insert(0, "sk_modalidade", range(1, len(dim_mod) + 1))
    f = (silver.merge(dim_part[["sk_participante", "id_anonimo"]], on="id_anonimo")
               .merge(dim_ed[["sk_edicao", "ano"]], left_on="ano_edicao", right_on="ano")
               .merge(dim_mod[["sk_modalidade", "modalidade"]], on="modalidade"))
    f["sk_faixa_etaria"] = f["idade_na_corrida"].map(faixa)
    f["qtd_kits"] = 1
    f["kg_alimentos"] = KG_POR_KIT
    primeira = f.groupby("sk_participante")["ano_edicao"].transform("min")
    f["ja_participou_antes"] = (f["ano_edicao"] > primeira).astype(int)
    fato = f[["sk_participante", "sk_edicao", "sk_faixa_etaria", "sk_modalidade", "idade_na_corrida",
              "qtd_kits", "kg_alimentos", "ja_participou_antes"]].sort_values(
        ["sk_edicao", "sk_participante"]).reset_index(drop=True)
    fato["idade_na_corrida"] = fato["idade_na_corrida"].astype("Int64")
    tabelas = dict(gold_fato_retirada_kit=fato, gold_dim_edicao=dim_ed, gold_dim_participante=dim_part,
                   gold_dim_faixa_etaria=dim_fx, gold_dim_modalidade=dim_mod)
    for nome, d in tabelas.items():
        d.to_sql(nome, con, index=False)
    registrar(con, "gold", 0, "Kits retirados na fato", len(fato))
    con.commit()
    con.close()


def validar_gold():
    con = conectar()
    q = lambda sql: con.execute(sql).fetchone()[0]
    erros = []
    for ano in FONTES:
        esperado = q(f"SELECT quantidade FROM silver_log_qualidade WHERE etapa='silver' AND ano_edicao={ano} "
                     f"AND verificacao LIKE 'Inscritos únicos finais%'")
        obtido = q(f"SELECT COUNT(*) FROM gold_fato_retirada_kit f JOIN gold_dim_edicao e USING(sk_edicao) WHERE e.ano={ano}")
        if esperado != obtido:
            erros.append(f"{ano}: Silver tem {esperado} e Gold tem {obtido}")
    orfaos = q("""SELECT COUNT(*) FROM gold_fato_retirada_kit f
                  LEFT JOIN gold_dim_participante p USING(sk_participante)
                  LEFT JOIN gold_dim_edicao e USING(sk_edicao)
                  LEFT JOIN gold_dim_faixa_etaria x USING(sk_faixa_etaria)
                  LEFT JOIN gold_dim_modalidade m USING(sk_modalidade)
                  WHERE p.sk_participante IS NULL OR e.sk_edicao IS NULL
                     OR x.sk_faixa_etaria IS NULL OR m.sk_modalidade IS NULL""")
    if orfaos:
        erros.append(f"{orfaos} linhas da fato sem dimensão correspondente")
    repetidos = q("SELECT COUNT(*) FROM (SELECT 1 FROM gold_fato_retirada_kit GROUP BY sk_participante, sk_edicao HAVING COUNT(*) > 1)")
    if repetidos:
        erros.append(f"{repetidos} pessoas repetidas na mesma edição")
    total_kits = q("SELECT SUM(qtd_kits) FROM gold_fato_retirada_kit")
    total_kg = q("SELECT SUM(kg_alimentos) FROM gold_fato_retirada_kit")
    if total_kg != total_kits * KG_POR_KIT:
        erros.append("total de kg diferente de kits x 2")
    registrar(con, "validacao", 0, "Validações da Gold com erro", len(erros), "; ".join(erros))
    con.commit()
    con.close()
    if erros:
        raise ValueError("Validação falhou: " + "; ".join(erros))
    return dict(kits=total_kits, kg=total_kg)


def minerar_dados():
    from sklearn.tree import DecisionTreeClassifier, export_text
    from sklearn.model_selection import StratifiedKFold, cross_val_predict
    from sklearn.metrics import accuracy_score, recall_score, precision_score, roc_auc_score
    con = conectar()
    d = pd.read_sql("""SELECT f.sk_participante, e.ano, p.sexo, x.faixa_etaria, f.idade_na_corrida,
                              f.ja_participou_antes
                       FROM gold_fato_retirada_kit f
                       JOIN gold_dim_edicao e USING(sk_edicao)
                       JOIN gold_dim_participante p USING(sk_participante)
                       JOIN gold_dim_faixa_etaria x USING(sk_faixa_etaria)""", con)
    ultimo = d["ano"].max()
    anos = d.groupby("sk_participante")["ano"].apply(set)
    d["voltou"] = [int(a + 1 in anos[s]) for a, s in zip(d["ano"], d["sk_participante"])]
    d["idade"] = d["idade_na_corrida"].fillna(d["idade_na_corrida"].median())
    d["feminino"] = (d["sexo"] == "Feminino").astype(int)
    atributos = ["idade", "feminino", "ja_participou_antes"]
    nomes = ["idade", "feminino", "ja_correu_antes"]
    base = (d[d["ano"] < ultimo].sort_values(["ano", "idade", "feminino", "ja_participou_antes", "voltou"], kind="mergesort")
            .reset_index(drop=True))
    X, y = base[atributos], base["voltou"]
    arvore = DecisionTreeClassifier(max_depth=2, min_samples_leaf=60, class_weight="balanced", random_state=42)
    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)
    prob_cv = cross_val_predict(arvore, X, y, cv=cv, method="predict_proba")[:, 1]
    prev_cv = (prob_cv >= 0.5).astype(int)
    arvore.fit(X, y)
    taxa_base = y.mean()
    metricas = [
        ("Registros usados (inscrições de edições que já têm edição seguinte)", len(base)),
        ("Taxa real de retorno na base (%)", round(taxa_base * 100, 1)),
        ("AUC (validação cruzada, 5 partes)", round(roc_auc_score(y, prob_cv), 3)),
        ("Acurácia (validação cruzada, %)", round(accuracy_score(y, prev_cv) * 100, 1)),
        ("Recall de quem volta (validação cruzada, %)", round(recall_score(y, prev_cv) * 100, 1)),
        ("Precisão de quem volta (validação cruzada, %)", round(precision_score(y, prev_cv) * 100, 1)),
    ]
    for nome, imp in zip(nomes, arvore.feature_importances_):
        metricas.append((f"Importância do atributo {nome} (%)", round(imp * 100, 1)))
    t = arvore.tree_
    caminho = {}
    def andar(no, conds):
        if t.children_left[no] == -1:
            caminho[no] = " E ".join(conds) if conds else "todos"
            return
        nome, lim = nomes[t.feature[no]], t.threshold[no]
        if nome == "idade":
            esq, dir_ = f"idade até {int(lim)} anos", f"idade de {int(lim) + 1} anos ou mais"
        else:
            esq, dir_ = f"{nome} = não", f"{nome} = sim"
        andar(t.children_left[no], conds + [esq])
        andar(t.children_right[no], conds + [dir_])
    andar(0, [])
    base["folha"] = arvore.apply(X)
    r = base.groupby("folha").agg(pessoas=("voltou", "size"), voltaram=("voltou", "sum"))
    r["taxa_retorno_pct"] = (r["voltaram"] / r["pessoas"] * 100).round(1)
    r["regra"] = [caminho[i] for i in r.index]
    r["comparacao"] = ["Acima da média" if v / 100 > taxa_base else "Abaixo da média" for v in r["taxa_retorno_pct"]]
    regras = r.sort_values("taxa_retorno_pct", ascending=False)[
        ["regra", "pessoas", "voltaram", "taxa_retorno_pct", "comparacao"]].reset_index(drop=True)
    perfil = (base.groupby(["faixa_etaria", "sexo", "ja_participou_antes"])["voltou"]
              .agg(pessoas="size", taxa_retorno_pct="mean").reset_index())
    perfil["taxa_retorno_pct"] = (perfil["taxa_retorno_pct"] * 100).round(1)
    atual = d[d["ano"] == ultimo].copy()
    taxa_folha = r["voltaram"] / r["pessoas"]
    atual["chance"] = taxa_folha.loc[arvore.apply(atual[atributos])].values
    proj = (atual.groupby("faixa_etaria").agg(inscritos=("chance", "size"), retornantes_esperados=("chance", "sum"))
            .reset_index())
    proj.loc[len(proj)] = ("Total", proj["inscritos"].sum(), proj["retornantes_esperados"].sum())
    proj["retornantes_esperados"] = proj["retornantes_esperados"].round(0).astype(int)
    proj.insert(0, "edicao_prevista", ultimo + 1)
    metricas.append((f"Retornantes esperados em {ultimo + 1} (inscritos de {ultimo})", int(proj["retornantes_esperados"].iloc[-1])))
    metricas = pd.DataFrame(metricas, columns=["metrica", "valor"])
    tabelas = dict(gold_mineracao_metricas=metricas, gold_mineracao_regras=regras,
                   gold_mineracao_perfil_retorno=perfil, gold_mineracao_previsao=proj)
    for nome, df in tabelas.items():
        df.to_sql(nome, con, index=False, if_exists="replace")
    with open(os.path.join(SAIDA, "arvore_decisao.txt"), "w", encoding="utf-8") as fh:
        fh.write(export_text(arvore, feature_names=nomes, decimals=1))
    registrar(con, "mineracao", 0, "Registros usados na árvore de decisão", len(base))
    con.commit()
    con.close()
    return metricas.set_index("metrica")["valor"].to_dict()

def exportar_csv():
    con = conectar()
    pasta = os.path.join(SAIDA, "gold")
    os.makedirs(pasta, exist_ok=True)
    for nome in ["gold_fato_retirada_kit", "gold_dim_edicao", "gold_dim_participante",
                 "gold_dim_faixa_etaria", "gold_dim_modalidade", "gold_mineracao_metricas",
                 "gold_mineracao_regras", "gold_mineracao_perfil_retorno", "gold_mineracao_previsao"]:
        pd.read_sql(f"SELECT * FROM {nome}", con).to_csv(
            os.path.join(pasta, nome.replace("gold_", "") + ".csv"), index=False, encoding="utf-8-sig")
    pd.read_sql("SELECT * FROM silver_log_qualidade", con).to_csv(
        os.path.join(SAIDA, "log_qualidade_dados.csv"), index=False, encoding="utf-8-sig")
    con.close()
