# Préparation aux questions du jury

Les renvois « p. » désignent les pages numérotées du rapport, les renvois « diapo » le support de soutenance.

## Les cinq points faibles à assumer

1. Les données sont synthétiques : les fraudes y sont plus régulières que dans la réalité, et les scores réels seraient plus bas.
2. Le délai de l'envoi à l'alerte dépasse 5 s au 95e centile (6,9 s) : l'objectif n'est atteint qu'en médiane.
3. Tout tourne sur un seul nœud : le débit maximal et le passage à l'échelle n'ont pas été mesurés.
4. Le premier réseau Keras extrapolait mal (0 % sur un paiement de 4 000 USD) ; le réseau corrigé ne s'effondre plus, mais au-delà de 5 000 USD son score reste sous son seuil (78,9 %).
5. Passer la nuit de 22 h–3 h à 22 h–6 h a légèrement baissé les scores de XGBoost (AUC-PR 0,974 → 0,973, fausses alertes 25 → 30) ; le choix a été fait pour la cohérence de la définition, pas pour le score.

## Méthode

**1. Pourquoi XGBoost plutôt que le réseau de neurones ?**
Sur le même test, XGBoost a la meilleure AUC-PR (0,973 contre 0,954) et plus de deux fois moins de fausses alertes (30 contre 71). Il gère les valeurs manquantes sans prétraitement et reste borné hors du domaine appris, alors que le réseau extrapole. (p. 20, 22–23 ; diapos 18, 21)

**2. Pourquoi l'AUC-PR et pas l'exactitude ou l'AUC-ROC ?**
Avec 0,35 % de fraudes, ne rien signaler donne 99,65 % d'exactitude. L'AUC-ROC reste élevée même quand les fausses alertes sont nombreuses, parce qu'elle se rapporte au très grand nombre de paiements normaux ; l'AUC-PR se rapporte aux alertes émises, ce qui compte pour l'analyste. (p. 13 ; diapo 16)

**3. Comment les seuils ont-ils été fixés ?**
Sur la validation, pour chaque modèle : le plus haut score qui détecte encore 90 % des fraudes. XGBoost 0,3305, Keras 0,7894, forêt 0,1536. Le seuil de gravité haute de XGBoost est 0,8176. Le test n'a servi qu'une fois. (p. 13, 18 ; diapos 16, 20)

**4. Pourquoi un découpage par date ?**
Un découpage au hasard mettrait des paiements futurs dans l'apprentissage, et les variables d'historique laisseraient fuir de l'information. Le test (04/06/2026 au 20/09/2026) est entièrement postérieur à l'apprentissage. (p. 17 ; diapo 13)

**5. Ces scores très élevés ne cachent-ils pas une fuite ?**
Trois garde-fous : découpage par date, variables calculées uniquement sur les paiements antérieurs, et la même valeur obtenue en rejouant le test dans la chaîne (AUC-PR 0,9727, écart maximal 2,3 × 10⁻¹⁰). La cause probable des scores élevés est le caractère synthétique des données, qui est dit comme une limite. (p. 17, 23, 25 ; diapos 13, 22)

**6. Pourquoi Welford ?**
Il met à jour moyenne et écart-type en ligne avec trois nombres par porteur, sans relire l'historique. C'est ce qui rend le calcul possible en flux et identique hors ligne. (p. 10–11 ; diapo 14)

## Données

**7. D'où viennent les données ?**
D'un jeu public de paiements simulés (Kaggle, simulateur Sparkov). Il a été choisi parce qu'il garde l'identité et l'historique complet de chaque porteur : 1 852 394 paiements, 9 651 fraudes, 999 porteurs, sur 730 jours. (p. 16 ; diapo 12)

**8. Qu'apporte vraiment l'historique du porteur ?**
Sans les variables d'historique, avec seulement les 11 variables du paiement et du porteur, l'AUC-PR tombe de 0,968 à 0,877 dans l'étude préliminaire. La distance au domicile, elle, ne sépare pas les classes (médiane 78 km dans les deux cas). (p. 16 ; diapo 36)

## Temps réel et fiabilité

**9. Pourquoi le 95e centile dépasse-t-il 5 s ?**
À cause du micro-lot : un paiement arrivé juste après le début d'un lot attend le suivant, et un lot prend 1 à 3 s sur le portable. Pistes : traitement continu, état des porteurs en mémoire, machine plus puissante. 23 alertes sur 25 sont arrivées en moins de 5 s. (p. 23 ; diapo 23)

**10. Que se passe-t-il si le traitement s'arrête ?**
Il reprend au dernier point de reprise sur HDFS, et le dédoublonnage sur 7 jours évite tout double comptage. Test : 1 500 paiements, arrêt de 30 s propre puis brutal, 0 perdu, 0 doublon, rattrapage en 91 s. (p. 23–24 ; diapo 24)

**11. Pourquoi Hive sur HBase plutôt qu'une copie des alertes ?**
Une table externe évite un second stockage et garde un seul état des alertes. Trois comptages indépendants donnent 1 039 alertes dans Hive, HBase et Kafka. (p. 24 ; diapo 25)

**12. Comment savoir que le modèle en production est celui qui a été évalué ?**
Par le rejeu de toute la période de test dans Kafka : 321 186 paiements notés, aucun manquant, mêmes 30 fausses alertes, écart maximal de score 2,3 × 10⁻¹⁰. Le même code de variables sert hors ligne et en direct, et 17 tests le vérifient. (p. 23, 32 ; diapo 22)

## Résultats et interprétation

**13. Pourquoi le premier Keras donnait-il 0 % à un paiement de 4 000 USD ?**
Extrapolation : l'écart réduit sur 24 h valait 86 écarts-types, très loin du domaine appris ; un réseau ReLU extrapole linéairement, parfois dans le mauvais sens. Le score du tableau de bord était identique à celui du modèle d'origine, donc ce n'était pas un bug. Correction : entrées bornées aux centiles 0,1–99,9 de l'apprentissage, logarithme signé des variables à longue queue, échelle robuste, fraudes pondérées, configuration choisie sur la validation. Le réseau retenu (256–128) est meilleur sur le test (AUC-PR 0,954 contre 0,943, 71 fausses alertes contre 85) et donne 100 % à ce paiement, 89,81 % à un paiement de 5 000 USD à 3 h chez un commerçant à plus de 5 000 km. Un premier essai limité au bornage et à la pondération n'avait donné que 3,86 %. (p. 9–10, 22–23 ; diapo 21)

**14. Quelles variables pèsent le plus ?**
Selon le gain de XGBoost : montant (19,3 %), paiement de nuit entre 22 h et 6 h (15,0 %), montant des dernières 24 h (12,0 %), catégorie (8,9 %), montant de la dernière heure (7,6 %). (p. 21 ; diapo 20)

## Organisation et contribution

**15. Qui a fait quoi ?**
Le travail a été mené collectivement : les quatre membres ont travaillé sur l'ensemble de la chaîne, de l'ingestion à la démonstration, sans répartition figée par composant. Chacun peut répondre sur chaque partie.

**16. Qu'est-ce qui est original ?**
Pas un algorithme nouveau, mais une chaîne complète et vérifiée : un seul code de variables hors ligne et en direct, une comparaison équitable de trois modèles sous la même règle de seuil, et des mesures de bout en bout (latence, reprise, équivalence, Hive sur HBase). (p. 34 ; diapo 30)

**17. Qu'est-ce qui casserait en production réelle ?**
Le volume (un seul nœud), la latence au 95e centile, la dérive des comportements (pas de réentraînement automatique) et l'absence de retour des analystes sur les étiquettes. (p. 25, 34–35 ; diapo 31)

**18. Pourquoi le réseau Keras ne réagit-il pas aux très grands montants ?**
Parce que les données d'apprentissage n'en contiennent pas : aucune fraude au-delà de 1 372 USD, aucun paiement à plus de 152 km du domicile. Sans bornage, le réseau apprend que les grands montants sont normaux (seuls des paiements normaux en ont) ; avec le bornage, il ne distingue plus les montants au-delà de la borne. C'est une limite des données, pas du code. (p. 43 ; diapo 32)

**19. Pourquoi ne pas garder le réseau entraîné avec votre générateur ?**
Sur les données générées, il est nettement meilleur (1 090 fraudes détectées sur 1 300, contre 672 pour XGBoost) et il alerte sur les 32 grands paiements de nuit. Mais sur les vrais paiements Kaggle, il produit 97 fausses alertes contre 71 ; la version moins pondérée (75) manque 4 grands paiements de nuit. Nous gardons le réseau qui produit le moins de fausses alertes sur des données réelles ; la suite est d'obtenir des données réalistes avec de grandes fraudes lointaines. (p. 43–44 ; diapo 32)
