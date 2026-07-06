# Databricks notebook source
from datetime import datetime
month_name = datetime.now().strftime("%b")

# COMMAND ----------

product_link_columns = ['product','productLink','id','productDataCreated']
product_data_columns = ['id','name','upc','owner']
product_review_columns = ['id','productLink','lastSeen','reviewContent','reviewRating','reviewWebsite','reviewData','reviewUser','reviewTitle','reviewDataDiscovered','reviewDataCreated','reviewSignature2','reviewSignature']
product_dim_columns = ['product_key','upc','base_size','c_brand_group','c_brand_expanded','c_category','c_flavors','c_form',
                                   'c_lifestage','c_price_class','c_segment','c_subcategory','c_subsegment','c_vendor','c_wheel_form','brand_low','item','brand_high','brand_owner','brand_owner_high','c_brand']
amazon_version_website = ['amazon.com','smile.amazon.com','amazon.ca','us.amazon.com']
columns_needed_processing = ['upc','id','link_id','product_id','reviewContent','reviewTitle','reviewRating','c_category','c_segment']
exclusion_theme_list = ['Dark/Ghost Kitchens','Lavender','Marigold','Grain Free Litter','No Scooping Litter']

# COMMAND ----------

#Constants for prefix/suffix
prefix = [
    "no",
    "low",
    "zero",
    "free of",
    "allergen",
    "allergic",
    "allergenic",
    "free from",
    "made without",
    "without",
    "non",
    "never",
    "none",
    "left out",
    "avoid",
    "unwanted",
    # Added for Litter refresh
    "little",
    "minimal",
    "eliminates",
    "does not",
    "free-from",
    "no added",
    "0%",
    "quick",
    "fast",
    "than",
    "as compared to",
    "unlike",
    "not"
]

suffix = [
    "free",
    "-free",
    "fiet",
    "intolerance",
    "formula",
    "not",
    "intolerant",
    "allergy",
    "resistant",
]

both_ps = ["sensitivity", "added", "sensitive"]

All_negative = list(set(prefix + suffix + both_ps))


# COMMAND ----------

exclusion_list_free_themes = ['Hormone Free',
'Carrageenan Free',
'Carb Free Diet',
'Grain Free',
'Gluten Free',
'Pesticide Free',
'GMO Free/Non-GMO',
'Cage/Pen Free',
'MSG Free',
'Ethoxyquin Free',
'Antibiotic and Hormone Free',
'Propylene Glycol Free',
'Soy Free',
'Starch Free',
'Tapioca Free',
'GMO Free/Non-GMO Litter',
'Low/No Dust Litter',
'Low/No Track Litter',
'Glyphosate Free',
'GMO Free/Non-GMO',
'Dander Free Litter',
'Fragrance Free/Unscented Litter',
 'No Artificial Flavors',
 'No Artificial Ingredients',
 'No Artificial Preservatives',
 'No Artificial Sweeteners',
 'Gum Free',
  'Lamb Free',
  'Beef Free',
  'Steroid Free',
   'Antibiotic Free'
 ]

# COMMAND ----------

prefix_defined = [
  "no",
  "without",
  "does not",
  "doesn't",
  "zero",
  "allergen",
  "allergens",
  "allergic",
  "does not have",
  "does not contain"
]
suffix_defined = [
  "free",
  "allergy",
  "allergies",
  "intolerance",
  "intolerant"
]
both_ps_defined = ['sensitivity','sensitive','sensitivities']
All_negative_defined = list(set(prefix_defined + suffix_defined + both_ps_defined))
free_themes_petfood_defined = ['Antibiotic Free','Gum Free','Lamb Free','Beef Free','Steroid Free']

# COMMAND ----------

ngram_theme_petfood = [
    
    "Bone Health",
    "Dash Diet",
    "Heart Health",
    "Dairy Alternatives",
    "Novel Protein",
    "Organ Protein",
    "Plant Based Protein",
    "Raw",
    "Liver Health"
]

ngram_theme_litter = [
    "Multicat Litterbox",
    "Stress Reducing Litter",
    "Tofu litter",
    "Eats Cat Litter",
    "Compostable Packaging: Litter",
    "Eco friendly Litter"
]


# COMMAND ----------

wood_litter_text = ') AND NOT ( "wood floor" OR "wood chip" OR "wood furniture" OR "wood table" OR "wood floors" OR "wood flooring" OR ("not" AND "wood litter") )'
food_trace_text = ' AND NOT ( ((trace) AND (no)) OR ((trace) AND (not)) OR ((trace) AND (without)) OR ((trace) AND (never)) )'
senior_pet_text =  ' AND NOT ( ( puppy AND NOT ( adult OR old OR senior ) ) OR ( kitten AND NOT ( adult OR old OR senior ) ) OR "month old" OR "week old" )'
clumping_litter_text = ' AND NOT ("not clump" OR "not clumping" OR "non clumping" OR "non clump")'

# COMMAND ----------

text_exclusion_dict = {}
text_exclusion_dict['Lifestage (ALL)']= ['old food','old dog food','old cat food','old vet','old brand'] 
text_exclusion_dict['Senior Pets'] = ['old food','old home','old cat food','old dog food','old brand','old formula','adult formula','one - year - old','pedigree','adult food','seven week','seven month','senior dog food','senior food','adult dry dog food','old pal food','seven dry food','seven food','senior can dog food','adult hp dry dog food','adult dog food','adult wet cat food','adult original dry cat food','adult kibble','old owner','adult wet dog food','adult cat food','adult dry food','few year old','senior formula','science diet','iam proactive health','royal canin','purina proplan','purina natural','purina pro plan','puppy food','purina kitten chow','pro plan','purina pro','purina kibble','purina cat chow','purina dog chow','purina','one yr old','two yr old','three yr old','four yr old','five yr old','six yr old','one and half year old','two and half year old','three and half year old','four and half year old','five and half year old','six and half year old','a year and half year old','one and a half year old','two and a half year old','three and a half year old','four and a half year old','five and a half year old','six and a half year old','a year and a half year old']
text_exclusion_dict['Skin and Coat Health'] = ['fur baby','fur babies'] 
text_exclusion_dict['Bone Health'] = ['bone borth']
text_exclusion_dict['Sustainable Litter'] = ['not sustainable']
text_exclusion_dict['Wood Litter'] = ['wood furniture','wood floor','wood floors','wood flooring','wood table','wood tables','wood furnitures','forest floor']
text_exclusion_dict['Walnut Litter'] = ['https','http']
text_exclusion_dict['Liver Health'] = ['purina']
text_exclusion_dict['Novel Protein'] = ['blue buffalo']
text_exclusion_dict['Whole Food Usage'] = ['whole animal - family','whole animal crew','whole animal family'] 
text_exclusion_dict['Potato Free'] = ['zero grain']
text_exclusion_dict['Clay Free Litter'] = ['other clay litter']
text_exclusion_dict['Grain Free Litter'] = ['grain of sand']
text_exclusion_dict['Biodegradable Litter'] = ['biodegradable bag']
text_exclusion_dict['Vet Recommended Litter'] = ['we recommend','we do recommend','vet bill'] 
text_exclusion_dict['Organic'] = ['not organic']
text_exclusion_dict['Antibiotic Free'] = ['vet','switching','uti','hill prescription']
text_exclusion_dict['Beef Free'] = ['zero grain','beef-rice blend','zero gran','beef flavor','beef sausage']
text_exclusion_dict['Fermented Foods'] = ['miso']
text_exclusion_dict['Lamb Free'] = ['pro plan','proplan','purina pro','purina lamb','poultry sensitivity','allergy to chicken','lamb mix','sensitive tummy','sensitivity to chicken','corn intolerance','lamb food','allergic to chicken','sensitive to chicken','sensitive towards poultry','lamb base food','stomach lamb','sensitive skin','except lamb','lamb formula','food sensitivity']
text_exclusion_dict['Customized DTC']= ['ollie','puppo']
text_exclusion_dict['Steroid Free'] = ['treat with steroid','food allergy']
text_exclusion_dict['Insect Protein'] = ['meal worm','mealworms','mealworm','meal worms']
text_exclusion_dict['Sourcing'] = ['meat source','source of the meat','protein source','source of protein','source of vitamin','source of the protein','source meat','source protein','animal source','source of nutrient','source of glucosamine','source of nutrition','life source','source of carbohydrate','meat/protein source',' meat , source']
text_exclusion_dict['Odor/Smell']= ['control odor','odor solution']
text_exclusion_dict['Infestation']=['heart worm','web','heartworm','heart worms']
text_exclusion_dict['Weight/Not filled properly'] = ['give','scoop out','wellness','break','full judgement','finish','full month','feed','serving']

# COMMAND ----------

themes_list = [
    "Raw Frozen",
    "Plant Based Protein",
    "Bone Health",
    "Farm Raised (Seafood)",
    "Milk Alternatives",
    "Dairy Alternatives"
  
]

free_words = [
    "no",
    "low",
    "zero",
    "free of",
    "allergen",
    "allergic",
    "allergenic",
    "free from",
    "0",
    "0%" "made without",
    "without",
    "non",
    "never",
    "none",
    "left out",
    "avoid",
    "unwanted",
    "exclude",
    "free",
    "fiet",
    "intolerance",
    "formula",
    "not",
    "intolerant",
    "allergy",
    "sensitivity",
    "added",
    "sensitive",
    "-free",
]

free_check_themes = ["Plant Based Protein"]

# Keywords on Theme level
keywords_lists = {
    "Bone Health": [["bones", "bone"], ["health", "healthy"], []],
    "Farm Raised (Seafood)": [
        ["fish", "seafood", "shrimp", "tilapia", "salmon", "cod"],
        ["farm", "farms", "farmed", "farm-raised", "farm raised"],
        [],
    ],
    "Dairy Alternatives": [
        ["milk", "milks", "dairy"],
        [
            "quinoa",
            "soy",
            "almond",
            "coconut",
            "oat",
            "rice",
            "hemp",
            "cashew",
            "nut",
            "nut-based",
            "macadamia",
            "pea",
            "black sesame",
            "seed",
        ],
        [],
    ],
   
    "Chicken Free": [
        ["chicken", "chickens"],
        [
            "allergen",
            "allergy",
            "allergic",
            "sensitivity",
            "sensitive",
            "intolerance",
            "intolerant",
            "free",
            "free from",
            "made without",
            "zero",
            "no",
            "without",
        ],
        [],
    ],
    "Plant Based Protein": [
        ["source of protein", "protein source", "protein", "proteins"],
        [
            "yam",
            "yams",
            "soya",
            "chickpea",
            "chickpeas",
            "soy",
            "bean",
            "beans",
            "pulses",
            "lentils",
            "lentil",
            "algae",
            "potato",
            "potatoes",
            "corn",
            "tofu",
            "peas",
            "pea",
            "legume",
            "legumes",
            "vegetable",
            "vegetables",
        ],
        [
            "plant protein",
            "plant based protein",
            "plant-based protein",
            "plant based",
            "plant base",
            "plant-based",
        ],
    ],
    "Raw Frozen": [["raw"], ["frozen"], []],
    "Carb Free Diet": [
        [
            "carb",
            "carbs",
            "carbohydrate",
            "carbohydrates",
            "carb-free",
            "carbohydrate-Free",
        ],
        ["no", "low", "lower", "zero", "free", "diet", "diets", "formula", "formulas"],
        [],
    ],
}


# Grammer rules for each theme
grammer_rules = {
    "Bone Health": r"""
                RP:
                {<ADJ><NOUN><CCONJ>?<NOUN>?}
                {<ADJ><NOUN><PUNCT|NOUN>{1,}}
                {<NOUN><CCONJ><NOUN><NOUN>?}
                {<NOUN><PROPN>}
                """,
    "Farm Raised (Seafood)": r"""
                 RP:
                 {<ADJ><PROPN>}
                 {<NOUN><PUNCT>?<VERB><NOUN>}
                """,
    "Milk Alternatives": r"""
                RP:
                {<PROPN><NOUN>}
                """,
    "Dairy Alternatives": r"""
                RP:
                {<PROPN><NOUN>}
                """,
    "Raw Frozen": r"""
                RP:
                {<PROPN><ADJ>}
                {<PROPN><PROPN>}
                """,
    "Chicken Free": r"""
                RP:
                {<DET|INTJ|NUM><PROPN|NOUN|PUNCT>*}
                {<PROPN><PROPN>}
                {<NOUN><ADJ>}
                }<PROPN><PROPN><PROPN>{
                """,
    "Carb Free Diet": r"""
                RP:
                {<DET|NUM><VERB>?<NOUN|PROPN|PUNCT>{1,}}
                {<ADJ><NOUN><ADP><NOUN>}
                {<ADJ><ADP|PUNCT>?<NOUN|PROPN>}
                {<VERB|NOUN|PUNCT>{1,}<CCONJ><NOUN><ADJ>}
                {<PROPN><NOUN|ADJ>}
                {<NOUN><PUNCT>?<ADJ>}
                """,
    "Plant Based Protein": r"""
                RP:
                {<ADJ><NOUN>}
                {<NOUN><ADP><NOUN><NOUN|PROPN|VERB>?}
                {<PROPN><PROPN>?<NOUN|PROPN|VERB>}
                {<NOUN|PROPN><NOUN|PROPN>}
                """,
}

# COMMAND ----------

ref_sts = '''No
Meat by-products
Rendered animal fats
Chemicals or fillers
Carrageenan, guar gum or xanthan gum
Corn or soy
Grains
Plant proteins
'''

other_sts = r'''GRAIN | POTATO | TAPIOCA | PLANT PROTEIN CONCENTRATES'''

# COMMAND ----------

pos_mappings = {'NN':'Noun','DT':'Determ','NNS':'Noun','VBG':'Verb','VBP':'Verb','JJ':'Adj','IN':'Preposition','PRP$':'Pronoun','JJR':'Adj',\
                'WDT':'Adverb','CC':'Conj','CD':'digit','EX':'ext','FW':'Foreign','JJR':'Adj','JJS':'Adj','LS':'List',\
               'MD':'Model','NNP':'Noun','NNPS':'Noun','PDT':'Determ','POS':'possesive','PRP':'Pronoun','RB':'Adverb','RBR':'Adverb',\
               'RBS':'Adverb','RP':'particle','TO':'TO','UH':'interjection','VB':'Verb','VBD':'Verb','VBN':'Verb','VBZ':'Verb','WDT':'Determ',\
               'WP':'Pronoun','WRB':'Adverb'}

# COMMAND ----------

# DBTITLE 1,Dictionary for same proximity
all_ngram_dict = {}
all_ngram_dict['Ingredients- General'] = 7
all_ngram_dict['Reformulation'] = 7
all_ngram_dict['Mold'] = 5
all_ngram_dict['Odor/Smell'] = 6
all_ngram_dict['Choking'] = 6
all_ngram_dict['Diarrhea/loose stool'] = 5
all_ngram_dict['Shedding'] = 5
all_ngram_dict['Asthma'] = 7
all_ngram_dict['Wellness'] = 6
all_ngram_dict['Unable to Locate In Store'] = 5
all_ngram_dict['Carry'] = 9
all_ngram_dict['Training'] = 6
all_ngram_dict['Vomiting'] = 9
all_ngram_dict['Product Appearance'] = 6
all_ngram_dict['Texture'] = 7
all_ngram_dict['Discontinued Product'] = 6
all_ngram_dict['Handles'] = 8
all_ngram_dict['Indoor'] = 6

petfood_ngram_dict = {}
petfood_ngram_dict['DNA / Personalized Nutrition'] = 6
petfood_ngram_dict['Specialized Diet '] = 6
petfood_ngram_dict['Picky/Finicky Eater'] = 7
petfood_ngram_dict['Weight Management'] = 6
petfood_ngram_dict['Insect Protein'] = 5

litter_ngram_dict = {}
litter_ngram_dict['Causal Support: Litter'] = 7
litter_ngram_dict['Out of Box Elimination: Litter'] = 7
litter_ngram_dict['Wood Litter'] = 6

# COMMAND ----------

# DBTITLE 1,Dictionary for petfood category for multiple proximity
petfood_multiple_ngram_dict = {}
petfood_multiple_ngram_dict[5]= {'Size of Kibble ': 'kibble,massive,tiny,small,smaller,smallest,large,larger,largest,huge,giant,big,bigger,biggest,piece,pieces,treat','Refuses to Eat/Acceptance':'eat,will not,would not,wont,touch,nose,turns up','Alternative Protein':'alternative protein,alternative proteins,alternate proteins,alternate protein,alt protein,alt proteins,insect protein,black soldier fly,mealworm,mealworms,meal worm,meal worms,beetle larvae,insect meal,cricket,protein,proteins,bsfl,dried larvae,hermetia illucens,soldier fly,soldier flies,plant protein,plant based proteins,plant-based proteins','Calming':'calm,him,her,dog,dogs,puppy,puppies,puppys,cat,cats,kitten,kittens,pet,pets','Ancestral/Instinctual':'raw,formula,formulas,formulation,formulations,feed,fed,feeds,feeding,eat,eats,eating,ate,give,gave,instinctual,diet,prey diet,prey diets,prey-diet,prey-diets,prey model,prey models,prey-model,prey-models,whole prey,whole-prey,barf diet,barf diets,biologically appropriate raw food,biologically appropriate raw food diet,bio-appropriate raw food,bio-appropriate raw food diet,bio appropriate raw food,bio appropriate raw food,bones and raw food,bones and raw food diet,bones & raw food,whole muscle,instinct diet'}
petfood_multiple_ngram_dict[6] = {'Refuses to Eat/Acceptance':'to eat,refuses,refuse,refusing,stopped,eat,eating','Active / Sport / Competition':'high,highly,active,competition,comoetitions,sport,sporting,duck dog, duck dogs,agility,herding,lure coursing,schutzhund','Taste':'dog,gobbled,gobbles,scarfed,scarfs,scarfing,inhaled,inhaling,inhales,inhale,dogs,pet,pets,cat,cats,kitten,kittens,puppy,puppies,refuses,refuse,refusing,refused,to eat,wont,will not,would not,eat,picky,finicky,tasty,taste,loves,love,like,likes,hate,hates,flavor,tastes,flavours,tasted,tasting,favorite flavor,favorite flavors,favorite flavour,favorite flavours','Alternative Protein': 'alternative protein,alternative proteins,alternate proteins,alternate protein,alt protein,alt proteins,insect protein,black soldier fly,mealworm,mealworms,meal worm,meal worms,beetle larvae,insect meal,bsfl,dried larvae,hermetia illucens,soldier fly,soldier flies,plant protein,plant based proteins,plant-based proteins,yam,yams,soya,chickpea,chickpeas,soy,bean,beans,pulses,lentils,lentil,algae, potato,potatoes,corn,tofu,peas,peas,legume,legumes','Food Traceability':'sourcing,sourced,local,locally,regional,locally-sourced,local-source,regionally-sourced,regional-source,#locallysourced,#localfood,#locallygrown,made in the usa,made in the us,made in china, made in the united states,ingredient,source','Lavender':'lavender,eat,eats,feed,feeds,fed,fedding,give,gave,gives,consume,consumes,consuming','Calming':'calming,calms,him,her,dog,dogs,puppy,puppies,puppys,cat,cats,kitten,kittens,pet,pets','Ancestral/Instinctual':'ancestral,diet,diets,prey diet,prey diets,prey-diet,prey-diets,prey model,prey models,prey-model,prey-models,whole prey,whole-prey,barf diet,barf diets,biologically appropriate raw food,biologically appropriate raw food diet,bio-appropriate raw food,bio-appropriate raw food diet,bio appropriate raw food,bio appropriate raw food,bones and raw food,bones and raw food diet,bones & raw food,whole muscle,instinct diet'}
petfood_multiple_ngram_dict[7] = {'Size of Kibble ': 'kibble,size,sizes,sizing,sized,piece,pieces,treat','Taste':'dog,dogs,pet,pets,cat,ctas,kitten,kittens,puppy,puppies,chows down,chowing down,chowed down','Alternative Protein': 'alternative protein,alternative proteins,alternate proteins,alternate protein,alt protein,alt proteins,insect protein,black soldier fly,mealworm,mealworms,meal worm,meal worms,beetle larvae,insect meal,bsfl,dried larvae,hermetia illucens,soldier fly,soldier flies,meat,cell based,cell-based,lab grown,lab-grown,cell-cultured,cell cultured,cellular,in vitro,in-vitro,plant protein,plant based proteins,plant-based proteins','Food Traceability': 'trace,food,ingredient,sourced,ingredients,us,sourcing,locally-sourced,local-source,regionally-sourced,regional-source,#locallysourced,#localfood,#locallygrown,made in the usa,made in the us,made in china, made in the united states'}
petfood_multiple_ngram_dict[9] = {'Active / Sport / Competition': 'hunting,dog,dogs,competition,competitions,sport,sporting,duck dog, duck dogs,agility,herding,lure coursing,schutzhund','Food Traceability':'traceability,food,trace,ingredint,ingredients,sourcing,sourced,chinese,locally-sourced,local-source,regionally-sourced,regional-source,#locallysourced,#localfood,#locallygrown,made in the usa,made in the us,made in china, made in the united statesx','Lavender':'lavender,anxiety,anxious,relax,relaxation,relaxing,relaxes,calms,calming,calmer,depression,depressed,stress,stressed'}

# COMMAND ----------

# DBTITLE 1,Dictionary for all category for multiple proximity
all_category_multiple_ngram_dict = {}

all_category_multiple_ngram_dict[4] = {'Foreign Object':'had,bone,hair,metal,plastic,rubber,glass,wood,wire,foreign object,foreign material,food,treat,piece,ingredient,bag,ingest,product,can'}

all_category_multiple_ngram_dict[5] = {'Expired Product':'went bad,product,food,kibble,expire,expired,expiration,exparation,best by date,use by date,gone bad,went bad','Pets enjoyment':'dog,dogs,cat,cats,kitten,kittens,puppy,puppies,like,likes,liked,love,loves,loved,goes crazy,go crazy,happy,happiest','Weight/Not filled properly':'bag,bags,package,packages,packaging,container,containers,cans,pail,pails,incorrect,weight,poundage,pounds,ounces,less,fewer,missing','Activity tracking':'pet,tracker,smart collar','Makes life easier':'makes,made,easy,easier','Customer Service':'call,calls,calling,purina,call center,customer service,customer support,consumer service,service rep,help desk','Damaged Package/Product':'can,cans,tin,tins,pouch,pouches,container,containers,swollen,swell,swells,swelled,dent,dents,dented,exploded,exploding,busted,leak, leaking,leaks,crushed,crushing,smashed,mashed,bulge,bulging,bulged,broken,broke,warped','Packaging Innovation':'change,can,cans,bag,bags,design,changing,better,worse,design,designs,designed,designing,changed,pouches,pouch'}

all_category_multiple_ngram_dict[6] = {'Foreign Object':'found,find,finding,discover,discovered,discovering,notice,noticed,bone,hair,metal,plastic,rubber,glass,wood,wire,foreign object,foreign material,food,treat,piece,ingredient,bag,ingest,product,can','Expired Product': 'expire,expired,expiration,exparation,best by date,use by date,spoiled,food,product,can,cans,gone bad,went bad','Pets enjoyment':'dog,dogs,cat,cats,kitten,kittens,puppy,puppies,cant get through,excited,excitement,gobbled,gobbles,scarfed,scarfs,scarfing,inhaled,inhaling,inhales,inhale,wait by bowl,waits by bowl,waiting by bowl,joy,joyful,hate,hates,hated,hating,dislike,dislikes,disliked','Value':'deal,deals,good,great,best,greatest,fair,price,prices,pricing,affordable,cost per Pound,cost per ounce,cost per lb,cost per oz,low price,low prices,discouted,discounts,discount,discounting','Resizing of Package':'smaller,bag,bags,package,packaging,can,cans,pail,pails,shrinkflation,new size,new sizes,new sizing','Sourcing':'local,locally,regionally,regional,sourced,sourcing,locally-sourced,local-source,regionally-sourced,regional-source,#locallysourced,#localfood,#locallygrown,made in the usa,made in china,made in united states,us sourcing,chinese sourcing','Connected devices':'use,app,apps,using,used,on the app,from the app,with the app,have the app,app store','Makes life easier':'life,easy,easier,daily,day to day','Customer Service':'customer,rep,representative,call center,customer service,customer support,consumer service,service rep,help desk','Damaged Package/Product':'bag,bags,package,packages,ripped,rip,rips,broken','Packaging Innovation':'container,containers,pail,pails,change,changing,better,worse,design,designs,designed,designing,changed'}

all_category_multiple_ngram_dict[7] = {'Pets enjoyment':'dog,enjoy,enjoyed,enjoys,enjoying,chows down,chowing down,chowed down,dogs,pet,pets,cat,cats,kitten,kittens,puppy,puppies','Value': 'value,good,great,best,better,affordable,cost per Pound,cost per ounce,cost per lb,cost per oz,low price,low prices,discouted,discounts,discount,discounting','Resizing of Package': 'make,making,makes,made,bag,bags,package,package,packages,can,cans,container,containers,pail,pails,smaller,bigger,new size,new sizes,new sizing','Activity tracking': 'tracker,tracking,monitor,monitoring,activity,exercise,gps,smart collar','Connected devices':'download,downloading,downloaded,app store,app,on the app,from the app,with the app,have the app','Customer Service':'issue,report,reported,reporting,reports,reporting,issues,problem,problems,call center,customer service,customer support,consumer service,service rep,help desk','Packaging Innovation':'new,packaging,change,packages,changed,changing,better,worse,container,design,designs.designed'}

all_category_multiple_ngram_dict[8] = {'Weight/Not filled properly':'bag,bags,can,cans,container,containers,package,packages,pail,pails,litter,bag,bags,can,cans,half,full,filled,empty,partially','Shipping Delays/issues': 'order,arrived,arrives,arriving,came,late'}

all_category_multiple_ngram_dict[9] = {'Resizing of Package':'resized,resizing,resize,shrink,shrank,shrunk,shrinking,bag,bags,cans,package,packaging,container,containers,pail,pails,shrinkflation,new size,new sizes,new sizing','Sourcing':'ingredients,ingredient,sourced,source,source,locally-sourced,local-source,regionally-sourced,regional-source,#locallysourced,#localfood,#locallygrown,made in the usa,made in china,made in united states,us sourcing,chinese sourcing','Shipping Delays/issues':'delay,shipping,shipped,ships,shipment,package,packages,packaging,delayed,delays,late,issue,issues,problem,problems'}

all_category_multiple_ngram_dict[10] = {'Resizing of Package':'package,packages,packaging,bag,can,cans,container,containers,pail,pails,change,changed,changing,changes,size,sizes,sizing,shrinkflation,new size,new sizes,new sizing'}

