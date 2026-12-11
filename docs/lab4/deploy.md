# Increment 4 — deploy pe GitHub Pages

**Site:** https://marius-04.github.io/LabPAD/ · **Repository:** https://github.com/Marius-04/LabPAD

## Ce se publică
Un frontend static ([site/index.html](../../site/index.html), [site/style.css](../../site/style.css)) care prezintă
proiectul: arhitectura, cele 4 incremente și măsurătorile din lab 3. Nu are backend și nu apelează API-ul.

## Pipeline
```
git commit (modificare în site/) → git push pe main → GitHub Actions: .github/workflows/pages.yml
  build:  checkout → în subsol se scriu hash-ul commit-ului și ora → upload-pages-artifact
  deploy: deploy-pages → https://marius-04.github.io/LabPAD/
```
Configurare făcută o singură dată: *Settings → Pages → Source: GitHub Actions*.
În paralel, `ci.yml` rulează testele (unit/contract → integrare → e2e) la fiecare push.

## Verificarea că un commit ajunge pe site
1. Se modifică un text în `site/index.html`, apoi `git commit` și `git push`.
2. În tab-ul *Actions*, workflow-ul `pages` trece prin `build` și `deploy` (aproximativ 30 s).
3. Se reîncarcă site-ul: apare textul nou, iar subsolul arată *Versiune: &lt;hash nou&gt;* și ora publicării.

Dovadă: commit-ul `5bdf809` a adăugat secțiunea „Deploy" pe pagină. A apărut pe site la ≈ 32 s după push,
cu subsolul *Versiune: 5bdf809 · publicat la 2026-12-11 10:40 UTC*.

## Limite
- Se publică doar pagina statică. Sistemul distribuit (Docker Compose) rulează local; nu este găzduit în cloud.
- Repository-ul trebuie să fie public (GitHub Pages gratuit).
