# Tournoi

App de tournoi à vies, synchronisée en direct entre tous les téléphones.

- `public/` : l'app (ce que les gens voient)
- `src/worker.js` : le petit serveur Cloudflare qui garde les données et les envoie en direct à tous les appareils

Pour mettre à jour l'app : remplace les fichiers sur GitHub, Cloudflare la redéploie tout seul.
