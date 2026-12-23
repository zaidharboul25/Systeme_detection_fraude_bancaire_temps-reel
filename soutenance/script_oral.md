# Script oral

## titre

Bonjour Monsieur, bonjour à toutes et à tous. Nous allons vous présenter notre projet de détection de fraude bancaire en temps réel, réalisé dans les modules Écosystème Big Data 2 et Processus décisionnel Big Data, sous l'encadrement du professeur Hassan Badir. Il s'agit d'une chaîne Big Data complète, construite à quatre, qui note chaque paiement par carte au moment où il a lieu.

## plan

La présentation suit six parties. Nous partirons du contexte, puis de la question à laquelle le projet répond. Nous décrirons ensuite la chaîne, les données, les variables et les modèles, avant de passer aux résultats mesurés. Une courte démonstration montrera un paiement suspect de bout en bout, et nous terminerons par les limites et les perspectives.

## contexte

Commençons par le contexte. La fraude à la carte se manifeste souvent par une rafale de paiements inhabituels. Dans une détection en différé, les paiements sont analysés par lots, souvent la nuit : quand l'alerte arrive, la rafale est déjà passée. Les règles fixes appliquées en direct ont l'autre défaut : elles utilisent les mêmes seuils pour tous les porteurs et produisent beaucoup de fausses alertes. Notre approche note chaque paiement dès son arrivée, en le comparant aux habitudes de son propre porteur.

## criteres

Avant de développer, nous avons fixé cinq critères chiffrés. Un rappel d'au moins zéro virgule quatre-vingts sur les fraudes : nous obtenons zéro virgule huit cent quatre-vingt-dix-neuf. Moins de cinq secondes entre l'envoi et l'alerte : c'est atteint en médiane, avec deux virgule huit secondes, mais pas au quatre-vingt-quinzième centile. Trois modèles comparés sur les mêmes données, aucune perte après un arrêt, et un écart négligeable entre la production et l'évaluation : ces trois critères sont atteints.

## question

Après le contexte, nous pouvons formuler la problématique : comment détecter une fraude à la carte au moment du paiement, en comparant chaque paiement à l'historique de son porteur, sur une chaîne Big Data complète et vérifiable ? Elle se décompose en trois sous-questions, que vous retrouverez avec la même couleur jusqu'à la conclusion. En indigo, traiter en flux sans perte. En orange, résumer l'historique d'un porteur sans relire tous ses paiements. En vert, choisir le modèle qui détecte le plus de fraudes avec le moins de fausses alertes.

## reponse

À chaque sous-question correspond une brique. Pour le flux, Spark Structured Streaming traite des micro-lots d'une seconde, avec un point de reprise sur HDFS et un retrait des doublons. Pour l'historique, l'état de chaque porteur est gardé dans HBase et mis à jour en ligne, ce qui permet de calculer vingt-quatre variables. Pour le choix du modèle, trois modèles sont comparés avec la même règle de seuil, sur les mêmes paiements. Le tout est restitué par une API et un tableau de bord, et c'est l'analyste qui décide.

## architecture

Voici l'architecture, qui suit le principe lambda. À gauche, les paiements sont publiés dans Kafka, avec l'identifiant du client comme clé. En haut, la couche temps réel : Spark Streaming calcule les variables, applique XGBoost et écrit profils et alertes dans HBase. En bas, la couche batch : HDFS garde tout l'historique en trois zones, Pig le nettoie, MapReduce le contrôle et Hive l'expose en SQL. Hive lit aussi directement les alertes de HBase. À droite, l'API et le tableau de bord restituent le tout. L'ensemble tourne en onze conteneurs sur une seule machine.

## parcours

Suivons maintenant un paiement. Il est publié dans Kafka ; comme la clé est le client, tous ses paiements arrivent dans l'ordre sur la même partition. Spark le lit dans un micro-lot d'une seconde et retire les doublons. Il lit l'état du porteur dans HBase, calcule les vingt-quatre variables et met l'état à jour. XGBoost donne un score : au-delà de zéro virgule trois trois zéro cinq, une alerte est créée, en gravité haute au-delà de zéro virgule huit un sept six. L'alerte est écrite dans HBase et Kafka, puis affichée par l'API.

## donnees

Les données viennent d'un jeu public de paiements simulés. Nous l'avons choisi parce qu'il conserve l'identité et l'historique complet de chaque porteur, ce que les jeux anonymisés habituels n'ont pas. Il compte un million huit cent cinquante-deux mille paiements sur deux ans, neuf mille six cent cinquante et une fraudes, soit zéro virgule cinquante-deux pour cent, et neuf cent quatre-vingt-dix-neuf porteurs. La chaîne batch l'a nettoyé sans perte : Pig n'a trouvé aucun doublon, et MapReduce recompte les sept cent trente jours en quarante et une secondes. La limite est claire : les données sont synthétiques.

## decoupage

Le découpage est fait par date, jamais au hasard. Les soixante-dix premiers pour cent de la période servent à l'apprentissage, les quinze suivants à la validation, et les quinze derniers au test. Un découpage au hasard aurait mis des paiements futurs dans l'apprentissage, et les variables d'historique auraient laissé fuir de l'information. La validation sert à arrêter Keras et à fixer les seuils ; le test n'est utilisé qu'une seule fois, pour la comparaison finale.

## variables

Pour chaque paiement, vingt-quatre variables sont calculées en trois familles : sept décrivent le paiement, quatre le porteur, et treize comparent le paiement à son historique. Les deux variables clés sont le rapport au montant habituel, r, et l'écart réduit, z. Moyenne et écart-type sont mis à jour par l'algorithme de Welford, qui ne garde que trois nombres par porteur. Par exemple, quatre mille dollars pour un porteur qui dépense en moyenne quatre-vingt-dix-huit dollars donnent un rapport d'environ quarante et un. Chaque variable n'utilise que les paiements antérieurs.

## modeles

Trois modèles ont été comparés avec les mêmes variables. XGBoost, quatre cents arbres en boosting de gradient, qui gère nativement les valeurs manquantes. La forêt aléatoire de Spark MLlib, cent arbres de profondeur douze, entraînée en cinq cent cinquante-sept secondes. Et un réseau Keras à deux couches cachées de deux cent cinquante-six et cent vingt-huit neurones, choisi parmi quatre configurations, avec les fraudes pondérées. Seul le réseau a des entrées transformées : bornées, passées au logarithme et mises à l'échelle ; un arbre ne dépend pas de l'échelle des variables.

## metrique

Comment les comparer ? Avec zéro virgule trente-cinq pour cent de fraudes au test, l'exactitude n'a pas de sens : ne rien signaler donne déjà quatre-vingt-dix-neuf virgule soixante-cinq pour cent. Nous utilisons l'aire sous la courbe précision-rappel, l'AUC-PR, qui résume le classement sur tous les seuils. La précision est la part des alertes qui sont de vraies fraudes, le rappel la part des fraudes détectées. Pour comparer équitablement, chaque modèle reçoit le même type de seuil, fixé sur la validation pour détecter quatre-vingt-dix pour cent des fraudes.

## resultats

Voici le résultat central, sur trois cent vingt et un mille paiements de test. XGBoost obtient une AUC-PR de zéro virgule neuf sept trois, contre zéro virgule neuf cinq quatre pour Keras et zéro virgule neuf zéro sept pour la forêt. Le rappel est proche pour les trois, ce qui est attendu puisque les seuils visent tous quatre-vingt-dix pour cent. La différence est dans les fausses alertes : trente pour XGBoost, soixante et onze pour Keras, trois cent cinquante pour la forêt. Sur le critère annoncé, XGBoost est retenu ; il est aussi premier sur toutes les autres métriques.

## courbes

Les courbes précision-rappel confirment ce classement sur l'ensemble des seuils : la courbe de XGBoost domine presque partout, et le point marqué est le seuil fixé sur la validation. Sa matrice de confusion : mille neuf fraudes détectées, cent treize manquées, et trente fausses alertes pour plus de trois cent vingt mille paiements légitimes. Quatre-vingt-dix-sept virgule un pour cent de ses alertes sont de vraies fraudes.

## importance

Qu'est-ce qui pèse dans la décision ? Selon le gain de XGBoost, d'abord le montant, puis le paiement de nuit, entre vingt-deux heures et six heures, et le montant cumulé des dernières vingt-quatre heures. Le tableau de droite montre l'effet du seuil : en le montant à zéro virgule huit un sept six, il ne reste que cinq fausses alertes, mais cent neuf fraudes sont manquées. Le seuil retenu est un compromis, et le seuil haut sert à marquer la gravité.

## keras

Pendant les essais, un paiement simulé de quatre mille dollars a reçu soixante-huit pour cent de XGBoost, trente-huit de la forêt, mais zéro de notre premier réseau Keras. Ce n'est pas un bug : c'est une extrapolation. L'écart réduit sur vingt-quatre heures vaut quatre-vingt-six écarts-types, bien au-delà de ce qui a été appris. Un réseau ReLU extrapole linéairement, parfois dans le mauvais sens, alors qu'un arbre reste dans ses feuilles. Nous avons donc réentraîné le réseau en bornant ses entrées à ce qu'il a vu, en passant les montants au logarithme, avec une échelle robuste et les fraudes pondérées. Le nouveau réseau est meilleur sur le test, zéro virgule neuf cinq quatre d'AUC-PR et soixante et onze fausses alertes, et ce paiement reçoit cent pour cent. Un paiement de cinq mille dollars à trois heures du matin, chez un commerçant à cinq mille kilomètres, passe de zéro à quatre-vingt-dix pour cent. XGBoost reste en production, mais c'est ce réseau corrigé que nous comparons.

## equivalence

Le XGBoost de production est-il bien celui que nous avons évalué ? Pour le vérifier, nous avons réinitialisé l'état des porteurs et rejoué toute la période de test dans Kafka, à deux cents paiements par seconde. Les trois cent vingt et un mille paiements ont été notés, sans aucun manquant, avec la même AUC-PR et les mêmes trente fausses alertes. Le plus grand écart de score est de deux virgule trois fois dix puissance moins dix : c'est l'effet d'un code de variables unique.

## latence

Côté temps réel, la latence a été mesurée sur trois cents paiements simulés. La médiane, deux virgule huit secondes, respecte l'objectif de cinq secondes ; le quatre-vingt-quinzième centile, six virgule neuf secondes, ne le respecte pas. La cause est le micro-lot : un paiement qui arrive juste après le début d'un lot attend le suivant, et sur notre portable un lot prend une à trois secondes. Vingt-trois alertes sur vingt-cinq sont arrivées en moins de cinq secondes. C'est notre première limite.

## reprise

Nous avons ensuite testé la reprise après un arrêt. Mille cinq cents paiements envoyés, et le traitement coupé pendant trente secondes, une fois proprement, une fois brutalement en tuant le processus. Dans les deux cas : mille cinq cents paiements notés, zéro perdu, zéro noté deux fois, et quatre-vingt-onze secondes pour tout rattraper. Le point de reprise sur HDFS et le dédoublonnage garantissent ce résultat : un arrêt ne coûte que du retard.

## hive

Dernier résultat : Hive interroge directement la table HBase des alertes, grâce à une table externe. Après le rejeu du test, trois comptages indépendants donnent le même nombre : mille trente-neuf alertes dans Hive, dans HBase et dans Kafka, soit exactement le nombre d'alertes de l'évaluation hors ligne. Les analystes peuvent donc interroger en SQL les alertes du temps réel, sans copie.

## demo

Passons à la démonstration. La chaîne a été démarrée avant la séance. Nous allons d'abord vérifier sur la page de la chaîne que tous les composants sont actifs, puis lancer le rejeu et voir les alertes arriver. Ensuite, nous saisirons un paiement suspect et suivrons son score en direct, retrouverons le porteur par son nom pour lancer la prédiction des trois modèles, et terminerons sur la comparaison des modèles. Si un écran ne répond pas, les captures en annexe prennent le relais.

## ecrans

Voici ce que l'analyste voit. À gauche, le paiement simulé a traversé toute la chaîne : on voit le score en direct, puis les scores des trois modèles sur le même paiement. À droite, le client est retrouvé par son nom ; ses paiements sont listés, les numéros de carte sont masqués, et un clic lance la prédiction. Chaque alerte affiche aussi ses motifs, comme un montant inhabituel ou une heure de nuit.

## bilan

Pour conclure, reprenons les trois sous-questions. Traiter en flux : deux virgule huit secondes en médiane, sans perte ni doublon après un arrêt. Comparer au porteur : vingt-quatre variables calculées de façon identique hors ligne et en direct. Choisir le modèle : XGBoost, avec une AUC-PR de zéro virgule neuf sept trois et trente fausses alertes sur le test. Notre contribution est une chaîne Big Data complète, de onze conteneurs, qui note chaque paiement au moment où il a lieu.

## limites

Ce travail a des limites, et chacune ouvre une suite. Le quatre-vingt-quinzième centile de latence dépasse cinq secondes : un traitement continu et un état des porteurs en mémoire y répondraient. Les données sont synthétiques : il faudrait des données réelles anonymisées. Le réseau Keras corrigé ne s'effondre plus, mais au-delà de cinq mille dollars son score reste sous son seuil : des contraintes de monotonie sur le montant y répondraient. Tout tourne sur un seul nœud : une grappe permettrait de mesurer le débit maximal. Enfin, le retour des analystes pourrait enrichir les étiquettes. Notre priorité serait la latence, puis la validation sur des données réelles.

## limite_donnees

Une limite vient des données elles-mêmes. Dans les données Kaggle, aucune fraude ne dépasse mille trois cent soixante-douze dollars, et aucun paiement n'a lieu à plus de cent cinquante-deux kilomètres du domicile. Sans bornage, le réseau apprend donc que les très grands montants sont normaux. Nous avons construit notre propre générateur, au format Kaggle, avec des scénarios réglables : grandes fraudes, fraudes lointaines, tests de carte, mais aussi grands achats normaux et voyages. Réentraîné avec ces données, le réseau détecte mille quatre-vingt-dix fraudes sur mille trois cents dans le test généré, contre six cent soixante-douze pour XGBoost, et il alerte sur les trente-deux grands paiements de nuit. Mais sur les vrais paiements Kaggle, il monte à quatre-vingt-dix-sept fausses alertes. Nous gardons donc le réseau actuel, qui en produit le moins, et nous retenons des données réalistes comme suite.

## merci

Merci pour votre attention. Nous sommes prêts à répondre à vos questions.

## a_etude

Diapositive de réserve. Avant le système final, une étude préliminaire a comparé cinq modèles avec un découpage soixante, vingt, vingt et un seuil au meilleur F1. XGBoost, HGB et LightGBM sont très proches ; XGBoost a été retenu parce qu'il est disponible à la fois hors ligne et dans Spark.

## a_ablation

Diapositive de réserve. Sans les variables d'historique, avec seulement les onze variables du paiement et du porteur, l'AUC-PR tombe de zéro virgule neuf six huit à zéro virgule huit sept sept. La distance au domicile ne sépare pas les classes : sa médiane est de soixante-dix-huit kilomètres dans les deux cas.

## a_loss

Diapositive de réserve. La perte de validation du réseau retenu descend régulièrement jusqu'à zéro virgule zéro zéro trente, et les deux courbes décroissent ensemble : pas de sur-apprentissage. La perte d'apprentissage est plus haute car les fraudes y pèsent dix fois plus. En validation, Keras atteint une AUC-PR de zéro virgule neuf six quatre deux, contre zéro virgule neuf sept quatre huit pour XGBoost.

## a_tests

Diapositive de réserve. Cinquante tests automatisés couvrent le calcul des variables, le scoring, l'API et le tableau de bord. Quarante-neuf réussissent ; le dernier interroge HDFS depuis la machine hôte et échoue quand cette adresse n'est pas configurée hors des conteneurs.

## a_s1

Secours de démonstration. La vue d'ensemble affiche les indicateurs et les alertes les plus récentes pendant le rejeu, avec leur gravité.

## a_s2

Secours de démonstration. Le formulaire de simulation permet de choisir un porteur et de saisir le montant, l'heure et la catégorie d'un paiement ; les habitudes du porteur sont affichées à côté. Le paiement est envoyé dans Kafka comme un vrai paiement.

## a_s3

Secours de démonstration. La recherche retrouve le porteur par son nom ; ses paiements sont listés avec les numéros de carte masqués, et un clic ouvre le détail.

## a_s4

Secours de démonstration. La page de comparaison montre, sur les mêmes paiements, les fausses alertes de chaque modèle à son seuil fixé sur la validation.
