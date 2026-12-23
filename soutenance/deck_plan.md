# Plan du support de soutenance

Source de vérité : le rapport (`rapport/rapport.pdf`, 49 pages). Les pages citées sont les numéros imprimés du rapport. Mise en forme : la présentation OSMOS de la soutenance ReqMind AI (police DM Sans, indigo, intercalaires numérotés, cartes, encadré « Idée clé »).

Couleurs des trois sous-questions, gardées de la diapo 7 à la diapo 30 : indigo = traiter en flux, orange = comparer au porteur, vert = choisir le modèle. Modèles : indigo = XGBoost, orange = Keras, gris-bleu = forêt Spark.

| Diapo | Partie | Titre d'action | Message à retenir | Visuel | Source |
|---|---|---|---|---|---|
| 1 | — | Détection de fraude bancaire en temps réel | Titre, groupe, encadrant, modules | Page de titre, logo EMSI | Couverture |
| 2 | — | Plan de la présentation | Six parties | Liste numérotée | — |
| 3 | 01 | Contexte | — | Intercalaire | — |
| 4 | 01 | Détecter la fraude au moment du paiement | Comparer chaque paiement aux habitudes de son porteur | 3 cartes | p. 2 |
| 5 | 01 | Cinq critères chiffrés, fixés avant le développement | Quatre atteints, le délai en médiane seulement | Tableau des critères | p. 3–4 |
| 6 | 02 | Problématique et démarche | — | Intercalaire | — |
| 7 | 02 | Comment noter chaque paiement en quelques secondes ? | Une question, trois sous-questions | Question encadrée + 3 cartes | p. 3 |
| 8 | 02 | Une réponse par sous-question | Un seul code de variables | 3 cartes + restitution | p. 6–9 |
| 9 | 03 | Architecture et méthodes | — | Intercalaire | — |
| 10 | 03 | Une architecture lambda à trois couches | Même calcul des variables partout | Schéma de la chaîne | p. 6–8 |
| 11 | 03 | Le parcours d'un paiement, de Kafka à l'écran | État exact du porteur à chaque paiement | 5 étapes numérotées | p. 7 |
| 12 | 03 | Un jeu public qui garde l'historique de chaque porteur | Données synthétiques, nettoyées sans perte | 3 chiffres + tableau batch | p. 16–17 |
| 13 | 03 | Un découpage par date, jamais au hasard | Pas de fuite du futur | Tableau du découpage | p. 17 |
| 14 | 03 | 24 variables : le paiement face à l'historique | Welford, r et z | 3 cartes + formule | p. 10–11 |
| 15 | 03 | Trois modèles, mêmes variables, mêmes données | Standardisation pour le réseau seul | 3 cartes A/B/C | p. 11–12, 18 |
| 16 | 03 | Une métrique adaptée aux fraudes rares, un seuil commun | AUC-PR, seuil à 90 % de rappel en validation | Cartes + formules | p. 13 |
| 17 | 04 | Résultats | — | Intercalaire | — |
| 18 | 04 | XGBoost l'emporte sur toutes les métriques | 30 fausses alertes contre 85 et 350 | Tableau + graphique | p. 20 |
| 19 | 04 | Le classement tient sur tous les seuils | 97,1 % des alertes sont de vraies fraudes | Courbes PR + matrice | p. 20–21 |
| 20 | 04 | Ce qui pèse dans la décision de XGBoost | Seuil = compromis | Importance + tableau des seuils | p. 21 |
| 21 | 04 | Un paiement de 4 000 USD noté 0 % par Keras | Extrapolation, pas un bug | 4 scores + 2 cartes | p. 14, 22–23 |
| 22 | 04 | En production, les mêmes scores qu'hors ligne | Écart 2,3 × 10⁻¹⁰ | 3 chiffres + protocole | p. 23 |
| 23 | 04 | Latence : 2,8 s en médiane, 6,9 s au 95e centile | Première limite | Tableau + chiffre | p. 23 |
| 24 | 04 | Reprise après arrêt : 0 perdu, 0 doublon | Un arrêt ne coûte que du retard | Tableau + mécanisme | p. 23–24 |
| 25 | 04 | Hive lit les alertes de HBase, sans copie | 1 039 = 1 039 = 1 039 | 3 chiffres | p. 24 |
| 26 | 05 | Démonstration | — | Intercalaire | — |
| 27 | 05 | Parcours de démonstration : cinq écrans | Plan B prêt | Tableau des étapes | p. 33, 37 |
| 28 | 05 | Ce que l'analyste voit à l'écran | Score en direct + trois modèles | 2 captures | p. 27–31 |
| 29 | 06 | Conclusion et perspectives | — | Intercalaire | — |
| 30 | 06 | Une chaîne complète, mesurée de bout en bout | Une réponse par sous-question | 3 piliers colorés | p. 34 |
| 31 | 06 | Des limites identifiées, des suites concrètes | Priorité : la latence | Tableau limites / perspectives | p. 25, 34–35 |
| 32 | 06 | Une limite des données, testée avec notre générateur | Gardé : le moins de fausses alertes sur les paiements réels | Tableau VP/FP/FN, Kaggle et données générées | p. 43–44 |
| 33 | — | Merci de votre attention | — | Clôture, logo EMSI | — |
| 34 | — | Questions | — | Intercalaire | — |
| 35 | Annexe | Étude préliminaire : cinq modèles comparés | XGBoost au niveau des meilleurs | Tableau | p. 15–16 |
| 36 | Annexe | L'historique du porteur fait la différence | 0,877 contre 0,968 | 3 chiffres + carte | p. 16 |
| 37 | Annexe | Keras apprend sans sur-apprendre | Courbes proches | Courbe de perte | p. 18–19 |
| 38 | Annexe | 50 tests automatisés, 49 réussis | Variables testées en priorité | Tableau | p. 32 |
| 39–42 | Annexe | Secours démo (1/4 à 4/4) | Plan B de la démonstration | Captures du tableau de bord | p. 27–31, 38–40 |

Budget : 33 diapositives principales, dont 8 intercalaires et la clôture ; environ 15 minutes de parole plus 4 à 5 minutes de démonstration, soit 19 à 20 minutes. Les 9 diapositives après « Questions » ne sont montrées qu'en réponse à une question.
