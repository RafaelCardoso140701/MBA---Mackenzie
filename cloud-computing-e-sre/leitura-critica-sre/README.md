# Leitura crítica sobre SRE e valor na nuvem

MBA | Cloud Computing e SRE | 27/11/2026

**Entrega:** [Atividade_SRE_Valor_na_Nuvem.pdf](Atividade_SRE_Valor_na_Nuvem.pdf) (2 páginas)

## 1. O problema

Segundo a McKinsey (2025, p. 1–2), apenas 10% das transformações em nuvem atingem todo o valor esperado. A causa não é a tecnologia, e sim o modelo operacional: processos manuais, aprovações por chamados e pouca integração entre desenvolvimento, operações e infraestrutura.

Na migração lift and shift, essas ineficiências apenas mudam de lugar: uma aplicação na nuvem que ainda depende de chamados para provisionar recursos e implantar continua lenta e sujeita a erro humano. O artigo também aponta a adoção parcial da SRE, como renomear a equipe de operações sem dar a ela automação nem autoridade (p. 3). Assim, a elasticidade e a automação da nuvem ficam subutilizadas.

## 2. A solução proposta

A SRE aplica engenharia de software às operações: torna a confiabilidade mensurável e compartilhada, reduz o trabalho manual repetitivo (toil) e equilibra velocidade e estabilidade.

**Engenharia de plataformas (p. 6).** Autosserviço, pipelines CI/CD e observabilidade substituem chamados por automação padronizada. Um pipeline com testes e rollback, por exemplo, permite implantar com menos intervenção manual e menos risco.

**Gerenciar resultados, não chamados (p. 6–7).** SLIs, SLOs e error budgets medem o que o usuário percebe. Uma meta como 99% das requisições da API em até 100 ms (exemplo do artigo) direciona o investimento para problemas reais, em vez de avaliar a equipe pelo número de chamados fechados.

## 3. Leitura crítica

### A. Evidências: o que verificar antes de usar os percentuais

Os percentuais servem como referência, não como garantia. O artigo promete 20–25% de eficiência e até 60–70% de redução no tempo de ciclo (p. 8), mas não apresenta metodologia: as fontes são apenas “in our experience” e “according to McKinsey analysis”. Os números também não são consistentes: o mesmo “60–70%” mede metas financeiras na p. 3 e tempo de ciclo na p. 8, e a Figura 1 refere-se só a casos bem-sucedidos. Some-se o conflito de interesse de quem vende essa transformação.

Antes de investir, eu verificaria amostra, período, custos e quanto do ganho vem da SRE e não de outras iniciativas. O próprio artigo propõe pilotos (lighthouse, Figura 4, p. 8), mas não mostra os resultados medidos neles. Minha sugestão é fazer o piloto em uma aplicação crítica registrando antes a linha de base (custo operacional, tempo de recuperação, frequência de implantações), para que a expansão dependa de evidências da própria empresa.

### C. Velocidade x confiabilidade: suspender implantações?

Sim, desde que a regra seja acordada antes com produto e engenharia. Com SLO de 99,9% em 30 dias, o orçamento é de 0,1% das requisições; esgotá-lo significa que o serviço já está abaixo do combinado, e novas mudanças tendem a piorar a situação. O próprio artigo cita como falha deixar a SRE sem autoridade para barrar software fora do padrão (p. 3).

Os riscos são atrasar correções urgentes, bloquear por metas mal calibradas e acumular mudanças que depois saem todas de uma vez, num deploy maior e mais arriscado. Por isso, eu abriria exceções documentadas para correções de segurança, mudanças que restauram o serviço e orçamento consumido por falha externa (como o provedor de nuvem), com critérios claros de retomada e implantação gradual com rollback. Assim, a confiabilidade é responsabilidade compartilhada, como defendem Beyer et al. (2018, cap. 1), e a decisão se apoia em monitoramento objetivo (cap. 4).

## Conclusão

Levar sistemas para a nuvem não basta: o valor depende de mudar a forma de operar. A SRE oferece o caminho, com automação, metas de confiabilidade e decisões baseadas em dados, mas os números do artigo precisam ser validados na própria empresa, e o error budget só funciona como regra acordada entre as equipes, não como imposição da SRE.

## Referências

- MCKINSEY & COMPANY. *Unlocking cloud value: achieving operational excellence through SRE*. Jun. 2025, p. 1–8.
- BEYER, B. et al. (org.). *The Site Reliability Workbook: Practical Ways to Implement SRE*. O’Reilly Media, 2018. Caps. 1 e 4. Disponível em: https://sre.google/workbook/.
