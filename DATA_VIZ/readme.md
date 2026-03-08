# README – Installation PBI Desktop et connexion aux données

## 1. Prérequis

- **Power BI Desktop** – [Télécharger](https://www.microsoft.com/fr-fr/download/details.aspx?id=58494)
- **Oracle Client for Microsoft Tools** – [Télécharger](https://www.oracle.com/database/technologies/appdev/ocmt.html)

---
## 2. Connexion à la base Oracle

Dans **Power BI Desktop** :

1. Cliquer sur **Obtenir des données**
2. Sélectionner **Oracle Database**
3. Renseigner les informations suivantes :

        Server : stendhal.iem:1521/enss2025
        Username : jb208860
        Password : jb208860
---
## 3. Mode de connexion

Le projet utilise une connexion **DirectQuery** vers la base Oracle.

- Les données ne sont pas stockées dans Power BI  
- Les requêtes sont exécutées directement sur la base Oracle  
- Les données restent à jour