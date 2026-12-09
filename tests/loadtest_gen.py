#!/usr/bin/env python3
"""Unit tests for the load-test generator (python3 stdlib only).

Checked (called from tests/loadtest_static.sh, so `make check` runs it; < 60 s):

  pool golden   pool-mode gen output is byte-identical to the base commit
                (sha256 of loadtest/data/{loader.yaml,fleet.json} of
                `gen_data.py --rate 50000 --duration 600`), so the new zipf mode
                cannot change what pool-mode runs measure.
  pmf           the Python rank sampler matches the exact pmf of the Zipf-like
                rank law (chi-square, p > 0.001, fixed seeds) for
                (N, s) in {(1000, 0), (1000, 0.8), (100000, 1.0), (50000, 1.2)}.
  values        the rank -> address/port/AS mappings are injective and land in
                the right spaces (own inside own prefixes, pub/priv outside any
                own prefix, ports in range, AS in the private range).
  determinism   same seed -> identical gen output; a different seed -> different
                populations.
  Bloblang      the generated loader's draw equals this Python reference for a
                fixed seed, record for record, by running the real mapping in the
                pinned Connect image (redpandadata/connect:4.121.0; skipped with
                a message only if Docker is absent). This is what proves the
                Bloblang twin of every rank -> value mapping.

Usage: python3 tests/loadtest_gen.py
"""
import base64
import hashlib
import ipaddress
import json
import math
import os
import random
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "loadtest"))
import gen_data  # noqa: E402
import flowpb  # noqa: E402

# sha256 at the base commit of `python3 loadtest/gen_data.py --rate 50000
# --duration 600` (pool mode, defaults): pool mode must stay byte-identical.
GOLDEN = {
    "loader.yaml": "042a4144365acba06ffe9ff025bb7605edff6cbdb91e14f22c9ad59d64667a95",
    "fleet.json": "90e276594716f7eb13f6d282273e8c1a3aad379bbb6ecad5b2863bfa54e9fcec",
}
CONNECT_IMAGE = "redpandadata/connect:4.121.0"

# ---------------------------------------------------------------------------
# Go math/rand replica: Redpanda Connect's random_int(seed:, min:, max:) draws
# min + Int63n(max-min+1) from rand.New(rand.NewSource(seed)), advancing per
# call, with Int63n's power-of-two mask / rejection. The generator's draw
# sequence is reproduced here to check the Bloblang mapping against the Python
# reference. COOKED is Go's rngCooked seeding table (math/rand/rng.go).

_COOKED = """
-4181792142133755926,-4576982950128230565,1395769623340756751,5333664234075297259,-6347679516498800754,9033628115061424579,
7143218595135194537,4812947590706362721,7937252194349799378,5307299880338848416,8209348851763925077,-7107630437535961764,
4593015457530856296,8140875735541888011,-5903942795589686782,-603556388664454774,-7496297993371156308,113108499721038619,
4569519971459345583,-4160538177779461077,-6835753265595711384,-6507240692498089696,6559392774825876886,7650093201692370310,
7684323884043752161,-8965504200858744418,-2629915517445760644,271327514973697897,-6433985589514657524,1065192797246149621,
3344507881999356393,-4763574095074709175,7465081662728599889,1014950805555097187,-4773931307508785033,-5742262670416273165,
2418672789110888383,5796562887576294778,4484266064449540171,3738982361971787048,-4699774852342421385,10530508058128498,
-589538253572429690,-6598062107225984180,8660405965245884302,10162832508971942,-2682657355892958417,7031802312784620857,
6240911277345944669,831864355460801054,-1218937899312622917,2116287251661052151,2202309800992166967,9161020366945053561,
4069299552407763864,4936383537992622449,457351505131524928,-8881176990926596454,-6375600354038175299,-7155351920868399290,
4368649989588021065,887231587095185257,-3659780529968199312,-2407146836602825512,5616972787034086048,-751562733459939242,
1686575021641186857,-5177887698780513806,-4979215821652996885,-1375154703071198421,5632136521049761902,-8390088894796940536,
-193645528485698615,-5979788902190688516,-4907000935050298721,-285522056888777828,-2776431630044341707,1679342092332374735,
6050638460742422078,-2229851317345194226,-1582494184340482199,5881353426285907985,812786550756860885,4541845584483343330,
-6497901820577766722,4980675660146853729,-4012602956251539747,-329088717864244987,-2896929232104691526,1495812843684243920,
-2153620458055647789,7370257291860230865,-2466442761497833547,4706794511633873654,-1398851569026877145,8549875090542453214,
-9189721207376179652,-7894453601103453165,7297902601803624459,1011190183918857495,-6985347000036920864,5147159997473910359,
-8326859945294252826,2659470849286379941,6097729358393448602,-7491646050550022124,-5117116194870963097,-896216826133240300,
-745860416168701406,5803876044675762232,-787954255994554146,-3234519180203704564,-4507534739750823898,-1657200065590290694,
505808562678895611,-4153273856159712438,-8381261370078904295,572156825025677802,1791881013492340891,3393267094866038768,
-5444650186382539299,2352769483186201278,-7930912453007408350,-325464993179687389,-3441562999710612272,-6489413242825283295,
5092019688680754699,-227247482082248967,4234737173186232084,5027558287275472836,4635198586344772304,-536033143587636457,
5907508150730407386,-8438615781380831356,972392927514829904,-3801314342046600696,-4064951393885491917,-174840358296132583,
2407211146698877100,-1640089820333676239,3940796514530962282,-5882197405809569433,3095313889586102949,-1818050141166537098,
5832080132947175283,7890064875145919662,8184139210799583195,-8073512175445549678,-7758774793014564506,-4581724029666783935,
3516491885471466898,-8267083515063118116,6657089965014657519,5220884358887979358,1796677326474620641,5340761970648932916,
1147977171614181568,5066037465548252321,2574765911837859848,1085848279845204775,-5873264506986385449,6116438694366558490,
2107701075971293812,-7420077970933506541,2469478054175558874,-1855128755834809824,-5431463669011098282,-9038325065738319171,
-6966276280341336160,7217693971077460129,-8314322083775271549,7196649268545224266,-3585711691453906209,-5267827091426810625,
8057528650917418961,-5084103596553648165,-2601445448341207749,-7850010900052094367,6527366231383600011,3507654575162700890,
9202058512774729859,1954818376891585542,-2582991129724600103,8299563319178235687,-5321504681635821435,7046310742295574065,
-2376176645520785576,-7650733936335907755,8850422670118399721,3631909142291992901,5158881091950831288,-6340413719511654215,
4763258931815816403,6280052734341785344,-4979582628649810958,2043464728020827976,-2678071570832690343,4562580375758598164,
5495451168795427352,-7485059175264624713,553004618757816492,6895160632757959823,-989748114590090637,7139506338801360852,
-672480814466784139,5535668688139305547,2430933853350256242,-3821430778991574732,-1063731997747047009,-3065878205254005442,
7632066283658143750,6308328381617103346,3681878764086140361,3289686137190109749,6587997200611086848,244714774258135476,
-5143583659437639708,8090302575944624335,2945117363431356361,-8359047641006034763,3009039260312620700,-793344576772241777,
401084700045993341,-1968749590416080887,4707864159563588614,-3583123505891281857,-3240864324164777915,-5908273794572565703,
-3719524458082857382,-5281400669679581926,8118566580304798074,3839261274019871296,7062410411742090847,-8481991033874568140,
6027994129690250817,-6725542042704711878,-2971981702428546974,-7854441788951256975,8809096399316380241,6492004350391900708,
2462145737463489636,-8818543617934476634,-5070345602623085213,-8961586321599299868,-3758656652254704451,-8630661632476012791,
6764129236657751224,-709716318315418359,-3403028373052861600,-8838073512170985897,-3999237033416576341,-2920240395515973663,
-2073249475545404416,368107899140673753,-6108185202296464250,-6307735683270494757,4782583894627718279,6718292300699989587,
8387085186914375220,3387513132024756289,4654329375432538231,-292704475491394206,-3848998599978456535,7623042350483453954,
7725442901813263321,9186225467561587250,-5132344747257272453,-6865740430362196008,2530936820058611833,1636551876240043639,
-3658707362519810009,1452244145334316253,-7161729655835084979,-7943791770359481772,9108481583171221009,-3200093350120725999,
5007630032676973346,2153168792952589781,6720334534964750538,-3181825545719981703,3433922409283786309,2285479922797300912,
3110614940896576130,-2856812446131932915,-3804580617188639299,7163298419643543757,4891138053923696990,580618510277907015,
1684034065251686769,4429514767357295841,-8893025458299325803,-8103734041042601133,7177515271653460134,4589042248470800257,
-1530083407795771245,143607045258444228,246994305896273627,-8356954712051676521,6473547110565816071,3092379936208876896,
2058427839513754051,-4089587328327907870,8785882556301281247,-3074039370013608197,-637529855400303673,6137678347805511274,
-7152924852417805802,5708223427705576541,-3223714144396531304,4358391411789012426,325123008708389849,6837621693887290924,
4843721905315627004,-3212720814705499393,-3825019837890901156,4602025990114250980,1044646352569048800,9106614159853161675,
-8394115921626182539,-4304087667751778808,2681532557646850893,3681559472488511871,-3915372517896561773,-2889241648411946534,
-6564663803938238204,-8060058171802589521,581945337509520675,3648778920718647903,-4799698790548231394,-7602572252857820065,
220828013409515943,-1072987336855386047,4287360518296753003,-4633371852008891965,5513660857261085186,-2258542936462001533,
-8744380348503999773,8746140185685648781,228500091334420247,1356187007457302238,3019253992034194581,3152601605678500003,
-8793219284148773595,5559581553696971176,4916432985369275664,-8559797105120221417,-5802598197927043732,2868348622579915573,
-7224052902810357288,-5894682518218493085,2587672709781371173,-7706116723325376475,3092343956317362483,-5561119517847711700,
972445599196498113,-1558506600978816441,1708913533482282562,-2305554874185907314,-6005743014309462908,-6653329009633068701,
-483583197311151195,2488075924621352812,-4529369641467339140,-4663743555056261452,2997203966153298104,1282559373026354493,
240113143146674385,8665713329246516443,628141331766346752,-4651421219668005332,-7750560848702540400,7596648026010355826,
-3132152619100351065,7834161864828164065,7103445518877254909,4390861237357459201,-4780718172614204074,-319889632007444440,
622261699494173647,-3186110786557562560,-8718967088789066690,-1948156510637662747,-8212195255998774408,-7028621931231314745,
2623071828615234808,-4066058308780939700,-5484966924888173764,-6683604512778046238,-6756087640505506466,5256026990536851868,
7841086888628396109,6640857538655893162,-8021284697816458310,-7109857044414059830,-1689021141511844405,-4298087301956291063,
-4077748265377282003,-998231156719803476,2719520354384050532,9132346697815513771,4332154495710163773,-2085582442760428892,
6994721091344268833,-2556143461985726874,-8567931991128098309,59934747298466858,-3098398008776739403,-265597256199410390,
2332206071942466437,-7522315324568406181,3154897383618636503,-7585605855467168281,-6762850759087199275,197309393502684135,
-8579694182469508493,2543179307861934850,4350769010207485119,-4468719947444108136,-7207776534213261296,-1224312577878317200,
4287946071480840813,8362686366770308971,6486469209321732151,-5605644191012979782,-1669018511020473564,4450022655153542367,
-7618176296641240059,-3896357471549267421,-4596796223304447488,-6531150016257070659,-8982326463137525940,-4125325062227681798,
-1306489741394045544,-8338554946557245229,5329160409530630596,7790979528857726136,4955070238059373407,-4304834761432101506,
-6215295852904371179,3007769226071157901,-6753025801236972788,8928702772696731736,7856187920214445904,-4748497451462800923,
7900176660600710914,-7082800908938549136,-6797926979589575837,-6737316883512927978,4186670094382025798,1883939007446035042,
-414705992779907823,3734134241178479257,4065968871360089196,6953124200385847784,-7917685222115876751,-7585632937840318161,
-5567246375906782599,-5256612402221608788,3106378204088556331,-2894472214076325998,4565385105440252958,1979884289539493806,
-6891578849933910383,3783206694208922581,8464961209802336085,2843963751609577687,3030678195484896323,-4429654462759003204,
4459239494808162889,402587895800087237,8057891408711167515,4541888170938985079,1042662272908816815,-3666068979732206850,
2647678726283249984,2144477441549833761,-3417019821499388721,-2105601033380872185,5916597177708541638,-8760774321402454447,
8833658097025758785,5970273481425315300,563813119381731307,-6455022486202078793,1598828206250873866,-4016978389451217698,
-2988328551145513985,-6071154634840136312,8469693267274066490,125672920241807416,-3912292412830714870,-2559617104544284221,
-486523741806024092,-4735332261862713930,5923302823487327109,-9082480245771672572,-1808429243461201518,7990420780896957397,
4317817392807076702,3625184369705367340,-6482649271566653105,-3480272027152017464,-3225473396345736649,-368878695502291645,
-3981164001421868007,-8522033136963788610,7609280429197514109,3020985755112334161,-2572049329799262942,2635195723621160615,
5144520864246028816,-8188285521126945980,1567242097116389047,8172389260191636581,-2885551685425483535,-7060359469858316883,
-6480181133964513127,-7317004403633452381,6011544915663598137,5932255307352610768,2241128460406315459,-8327867140638080220,
3094483003111372717,4583857460292963101,9079887171656594975,-384082854924064405,-3460631649611717935,4225072055348026230,
-7385151438465742745,3801620336801580414,-399845416774701952,-7446754431269675473,7899055018877642622,5421679761463003041,
5521102963086275121,-4975092593295409910,8735487530905098534,-7462844945281082830,-2080886987197029914,-1000715163927557685,
-4253840471931071485,-5828896094657903328,6424174453260338141,359248545074932887,-5949720754023045210,-2426265837057637212,
3030918217665093212,-9077771202237461772,-3186796180789149575,740416251634527158,-2142944401404840226,6951781370868335478,
399922722363687927,-8928469722407522623,-1378421100515597285,-8343051178220066766,-3030716356046100229,-8811767350470065420,
9026808440365124461,6440783557497587732,4615674634722404292,539897290441580544,2096238225866883852,8751955639408182687,
-7316147128802486205,7381039757301768559,6157238513393239656,-1473377804940618233,8629571604380892756,5280433031239081479,
7101611890139813254,2479018537985767835,7169176924412769570,-1281305539061572506,-7865612307799218120,2278447439451174845,
3625338785743880657,6477479539006708521,8976185375579272206,-3712000482142939688,1326024180520890843,7537449876596048829,
5464680203499696154,3189671183162196045,6346751753565857109,-8982212049534145501,-6127578587196093755,-245039190118465649,
-6320577374581628592,7208698530190629697,7276901792339343736,-7490986807540332668,4133292154170828382,2918308698224194548,
-7703910638917631350,-3929437324238184044,-4300543082831323144,-6344160503358350167,5896236396443472108,-758328221503023383,
-1894351639983151068,-307900319840287220,-6278469401177312761,-2171292963361310674,8382142935188824023,9103922860780351547,
4152330101494654406
""".strip()

RNG_LEN, RNG_TAP, RNG_MASK, INT32MAX = 607, 273, (1 << 63) - 1, (1 << 31) - 1


def _seedrand(x):
    a, q, r = 48271, 44488, 3399
    hi, lo = x // q, x % q
    x = a * lo - r * hi
    if x < 0:
        x += INT32MAX
    return x


class GoRand:
    """rand.New(rand.NewSource(seed)) of Go's math/rand."""

    COOKED = None  # filled in below from the wrapped table

    def __init__(self, seed):
        self.tap = 0
        self.feed = RNG_LEN - RNG_TAP
        seed = seed % INT32MAX
        if seed < 0:
            seed += INT32MAX
        if seed == 0:
            seed = 89482311
        x = seed
        vec = [0] * RNG_LEN
        for i in range(-20, RNG_LEN):
            x = _seedrand(x)
            if i >= 0:
                u = (x << 40) & 0xFFFFFFFFFFFFFFFF
                x = _seedrand(x)
                u ^= (x << 20) & 0xFFFFFFFFFFFFFFFF
                x = _seedrand(x)
                u ^= x & 0xFFFFFFFFFFFFFFFF
                u ^= GoRand.COOKED[i] & 0xFFFFFFFFFFFFFFFF
                vec[i] = u & 0xFFFFFFFFFFFFFFFF
        self.vec = vec

    def uint64(self):
        self.tap = (self.tap - 1) % RNG_LEN
        self.feed = (self.feed - 1) % RNG_LEN
        x = (self.vec[self.feed] + self.vec[self.tap]) & 0xFFFFFFFFFFFFFFFF
        self.vec[self.feed] = x
        return x

    def int63(self):
        return self.uint64() & RNG_MASK

    def int63n(self, n):
        if n & (n - 1) == 0:
            return self.int63() & (n - 1)
        maxv = (1 << 63) - 1 - (1 << 63) % n
        v = self.int63()
        while v > maxv:
            v = self.int63()
        return v % n

    def random_int(self, mn, mx):
        return mn + self.int63n(mx - mn + 1)


GoRand.COOKED = [int(v) for v in re.sub(r"\s+", "", _COOKED).split(",")]

# ---------------------------------------------------------------------------
# chi-square p-value (regularized upper incomplete gamma), stdlib only


def _gammaincc(a, x):
    """Q(a, x) = Gammainc(a,x)/Gamma(a) (series below a+1, Lentz CF above)."""
    if x < 0 or a <= 0:
        return float("nan")
    if x == 0:
        return 1.0
    gln = math.lgamma(a)
    if x < a + 1.0:  # series for P(a,x), Q = 1 - P
        ap = a
        term = 1.0 / a
        s = term
        for _ in range(10000):
            ap += 1.0
            term *= x / ap
            s += term
            if abs(term) <= abs(s) * 1e-16:
                break
        return 1.0 - s * math.exp(-x + a * math.log(x) - gln)
    tiny = 1e-300
    b = x + 1.0 - a
    c = 1.0 / tiny
    d = 1.0 / b if b else tiny
    h = d
    for i in range(1, 10000):
        an = -i * (i - a)
        b += 2.0
        d = an * d + b
        if abs(d) < tiny:
            d = tiny
        c = b + an / c
        if abs(c) < tiny:
            c = tiny
        d = 1.0 / d
        de = d * c
        h *= de
        if abs(de - 1.0) <= 1e-16:
            break
    return h * math.exp(-x + a * math.log(x) - gln)


def chisq_p(observed, expected):
    """Chi-square p-value of observed vs expected counts, merging bins so every
    merged expected count is >= 5 (the classic requirement for the test)."""
    groups = []
    o_acc = e_acc = 0.0
    for o, e in zip(observed, expected):
        o_acc += o
        e_acc += e
        if e_acc >= 5.0:
            groups.append((o_acc, e_acc))
            o_acc = e_acc = 0.0
    if e_acc > 0 or o_acc > 0:
        if groups:
            o, e = groups[-1]
            groups[-1] = (o + o_acc, e + e_acc)
        else:
            groups.append((o_acc, e_acc))
    chi2 = sum((o - e) ** 2 / e for o, e in groups if e > 0)
    df = len(groups) - 1
    if df < 1:
        return 1.0
    return _gammaincc(df / 2.0, chi2 / 2.0)


# ---------------------------------------------------------------------------
# helpers: run gen_data in-process into a temp dir (hermetic; every flag given
# so no LOADTEST_* env of the caller can change the output)


def gen(args, data_dir):
    old_argv, old_data, old_stdout = sys.argv[:], gen_data.DATA, sys.stdout
    sys.argv = ["gen_data.py"] + args
    gen_data.DATA = data_dir
    class _Sink:
        def write(self, s):
            pass

        def flush(self):
            pass
    sys.stdout = _Sink()
    try:
        gen_data.main()
    finally:
        sys.argv, gen_data.DATA, sys.stdout = old_argv, old_data, old_stdout


def t_pool_golden(errs):
    with tempfile.TemporaryDirectory() as d:
        gen(["--cardinality", "pool", "--rate", "50000", "--duration", "600",
             "--pool", "20000", "--seed", "42", "--threads", "1"], d)
        for name, want in GOLDEN.items():
            got = hashlib.sha256(open(os.path.join(d, name), "rb").read()).hexdigest()
            if got != want:
                errs.append("pool mode %s is not byte-identical to the base commit: "
                            "sha256 %s != %s" % (name, got, want))


def t_sampler_pmf(errs):
    for n, s in ((1000, 0), (1000, 0.8), (100000, 1.0), (50000, 1.2)):
        m = max(10 * n, 20000)
        rnd = random.Random(1234 + n)
        counts = [0] * (n + 1)
        for _ in range(m):
            counts[gen_data.rank_from_u(rnd.random(), n, s)] += 1
        pmf = gen_data.rank_pmf(n, s)
        p = chisq_p(counts[1:], [m * pk for pk in pmf])
        if p <= 0.001:
            errs.append("rank sampler does not match the pmf (N=%d, s=%s): "
                        "chi-square p=%.2g <= 0.001" % (n, s, p))


def t_values(errs):
    seed = 42
    p = dict(gen_data.ZIPF_PARAMS)
    p.update({"src_addrs": 600, "dst_addrs": 600, "src_ports": 400,
              "dst_ports": 60, "as_pairs": 300})
    zc = gen_data.zipf_constants(seed, p)
    exporters, _, own4, own6 = gen_data.build_fleet(random.Random(seed))
    own4 = [ipaddress.ip_network(c) for c, _, _ in own4]
    own6 = [ipaddress.ip_network(c) for c, _, _ in own6]
    pub4nets = [ipaddress.ip_network("%d.0.0.0/8" % o) for o in zc["pub4"]]

    for field in ("src_addr", "dst_addr"):
        for fam in (4, 6):
            c = zc[field][str(fam)]
            vals = set()
            for rank in range(1, c["n"] + 1):
                a = gen_data.zipf_addr(c, fam, rank, zc["pub4"])
                vals.add(a)
                cls, _ = gen_data.zipf_class(c, rank)
                ip = ipaddress.ip_address(a)
                own = own4 if fam == 4 else own6
                in_own = any(ip in net for net in own)
                if cls == "own" and not in_own:
                    errs.append("%s v%d rank %d: own address %s is outside every own prefix"
                                % (field, fam, rank, ip))
                if cls != "own" and in_own:
                    errs.append("%s v%d rank %d: %s address %s is inside an own prefix"
                                % (field, fam, rank, cls, ip))
                if cls == "pub":
                    space = pub4nets if fam == 4 else \
                        [ipaddress.ip_network("2a00:1450::/32")]
                    if not any(ip in net for net in space):
                        errs.append("%s v%d rank %d: pub address %s is outside the public space"
                                    % (field, fam, rank, ip))
                if cls == "priv":
                    space = [ipaddress.ip_network("172.16.0.0/12")] if fam == 4 else \
                        [ipaddress.ip_network("fd99::/16")]
                    if not any(ip in net for net in space):
                        errs.append("%s v%d rank %d: priv address %s is outside 172.16/12 (fd99::/16)"
                                    % (field, fam, rank, ip))
            if len(vals) != c["n"]:
                errs.append("%s v%d: %d distinct addresses for %d ranks (not injective)"
                            % (field, fam, len(vals), c["n"]))

    sp, dp, ap = zc["src_port"], zc["dst_port"], zc["as_pair"]
    vals = [gen_data.zipf_src_port(sp, r) for r in range(1, sp["n"] + 1)]
    if len(set(vals)) != sp["n"]:
        errs.append("src_port: mapping is not injective")
    if not all(1024 <= v <= 65535 for v in vals):
        errs.append("src_port: value outside 1024..65535")
    vals = [gen_data.zipf_dst_port(dp, r) for r in range(1, dp["n"] + 1)]
    if len(set(vals)) != dp["n"]:
        errs.append("dst_port: mapping is not injective")
    if vals[:8] != gen_data.COMMON_DST_PORTS:
        errs.append("dst_port: ranks 1..8 do not map to the common ports")
    if any(v in gen_data.COMMON_DST_PORTS for v in vals[8:]):
        errs.append("dst_port: rank >= 9 maps to a common port")
    if not all(1 <= v <= 65535 for v in vals):
        errs.append("dst_port: value outside 1..65535")
    pairs = [gen_data.zipf_as_pair(ap, r) for r in range(1, ap["n"] + 1)]
    if len(set(pairs)) != ap["n"]:
        errs.append("as_pair: pairs are not distinct")
    if len(set(s for s, _ in pairs)) != ap["n"] or len(set(d for _, d in pairs)) != ap["n"]:
        errs.append("as_pair: src_as or dst_as values repeat")
    if not all(4200000000 <= v <= 4294967294 for pair in pairs for v in pair):
        errs.append("as_pair: value outside the private AS range 4200000000..4294967294")


def t_determinism(errs):
    args = ["--cardinality", "zipf", "--rate", "1000", "--duration", "2",
            "--pool", "16", "--threads", "1", "--src-addrs", "600",
            "--dst-addrs", "600", "--src-ports", "400", "--dst-ports", "60",
            "--as-pairs", "300"]
    # same seed -> identical gen output
    with tempfile.TemporaryDirectory() as d1, tempfile.TemporaryDirectory() as d2:
        gen(args + ["--seed", "42"], d1)
        gen(args + ["--seed", "42"], d2)
        for name in ("loader.yaml", "fleet.json"):
            if open(os.path.join(d1, name), "rb").read() != \
                    open(os.path.join(d2, name), "rb").read():
                errs.append("same seed: %s differs between two gen_data runs" % name)
    # different seed -> different populations (constants and address values)
    p = dict(gen_data.ZIPF_PARAMS)
    p.update({"src_addrs": 600, "dst_addrs": 600, "src_ports": 400,
              "dst_ports": 60, "as_pairs": 300})
    z42, z43 = gen_data.zipf_constants(42, p), gen_data.zipf_constants(43, p)
    if z42["src_addr"]["4"]["mo"] == z43["src_addr"]["4"]["mo"]:
        errs.append("different seed: same own-v4 multiplier")
    v42 = {gen_data.zipf_addr(z42["src_addr"]["4"], 4, r, z42["pub4"])
           for r in range(1, 421)}
    v43 = {gen_data.zipf_addr(z43["src_addr"]["4"], 4, r, z43["pub4"])
           for r in range(1, 421)}
    if v42 == v43:
        errs.append("different seed: identical src_addr populations")


def docker_ok():
    try:
        r = subprocess.run(["docker", "version", "--format", "{{.Server.Version}}"],
                           capture_output=True, timeout=30)
        return r.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def t_bloblang(errs):
    if not docker_ok():
        print("loadtest_gen: SKIP Bloblang parity (Docker not available)")
        return
    with tempfile.TemporaryDirectory() as d:
        gen(["--cardinality", "zipf", "--rate", "400", "--duration", "1",
             "--pool", "8", "--seed", "42", "--threads", "1", "--src-addrs", "200",
             "--dst-addrs", "200", "--src-ports", "50", "--dst-ports", "12",
             "--as-pairs", "30"], d)
        loader = open(os.path.join(d, "loader.yaml")).read()
        cfg = re.sub(r"^    count: .*$", "    count: 3", loader, flags=re.M)
        cfg = re.sub(r"^    interval: .*$", '    interval: ""', cfg, flags=re.M)
        cfg = re.sub(r"^  threads: .*$", "  threads: 1", cfg, flags=re.M)
        cfg = cfg.split("\noutput:")[0] + "\n" + '''    - mapping: |
        root.key = @key
        root.hex = content().encode("hex")
        root.dec = ("\\n" + content().string()).bytes()
    - branch:
        request_map: 'root = this.dec'
        processors:
          - protobuf:
              operator: to_json
              message: sanzu.FlowEnvelope
              import_paths: [ /connect/proto ]
              use_proto_names: true
        result_map: 'root.dec = this.flow'
output: { stdout: {} }
logger: { level: WARN }
'''
        cfgpath = os.path.join(d, "check.yaml")
        open(cfgpath, "w").write(cfg)
        os.chmod(d, 0o755)
        r = subprocess.run(["docker", "run", "--rm",
                            "-v", ROOT + "/connect:/connect:ro",
                            "-v", d + ":/t:ro", CONNECT_IMAGE, "run", "/t/check.yaml"],
                           capture_output=True, timeout=180)
        if r.returncode != 0:
            errs.append("Bloblang parity: loader run failed: %s"
                        % r.stderr.decode()[-400:])
            return
        fleet = json.load(open(os.path.join(d, "fleet.json")))
        zc = fleet["zipf"]["fields"]
        rngs = [GoRand(s) for s in zc["draw_seeds"]]
        s4, s6 = zc["src_addr"]["4"], zc["src_addr"]["6"]
        d4, d6 = zc["dst_addr"]["4"], zc["dst_addr"]["6"]
        n = 0
        for line in r.stdout.decode().splitlines():
            if not line.strip():
                continue
            rec = json.loads(line)
            flow = rec["dec"]
            fam = 4 if flow["etype"] == 2048 else 6
            # per flow, the generate input drew the next value of each seeded
            # node: the same sequence the GoRand replica produces here
            u_sa, u_da, u_sp, u_dp, u_ap = [g.int63n(2 ** 32) / 2 ** 32 for g in rngs]
            sc, dc = (s4, d4) if fam == 4 else (s6, d6)
            rs = gen_data.rank_from_u(u_sa, sc["n"], sc["s"])
            rd = gen_data.rank_from_u(u_da, dc["n"], dc["s"])
            rq = gen_data.rank_from_u(u_sp, zc["src_port"]["n"], zc["src_port"]["s"])
            rr = gen_data.rank_from_u(u_dp, zc["dst_port"]["n"], zc["dst_port"]["s"])
            ra = gen_data.rank_from_u(u_ap, zc["as_pair"]["n"], zc["as_pair"]["s"])
            want = {
                "src_addr": gen_data.zipf_addr(sc, fam, rs, zc["pub4"]),
                "dst_addr": gen_data.zipf_addr(dc, fam, rd, zc["pub4"]),
                "src_port": gen_data.zipf_src_port(zc["src_port"], rq),
                "dst_port": gen_data.zipf_dst_port(zc["dst_port"], rr),
                "src_as": gen_data.zipf_as_pair(zc["as_pair"], ra)[0],
                "dst_as": gen_data.zipf_as_pair(zc["as_pair"], ra)[1],
            }
            got = {"src_addr": base64.b64decode(flow["src_addr"]),
                   "dst_addr": base64.b64decode(flow["dst_addr"]),
                   "src_port": flow["src_port"], "dst_port": flow["dst_port"],
                   "src_as": flow["src_as"], "dst_as": flow["dst_as"]}
            for k, v in want.items():
                if got[k] != v:
                    errs.append("Bloblang parity: flow %d field %s: loader %r != "
                                "Python reference %r (u=%r)" % (n, k, got[k], v, u_sa))
            # the length prefix must cover the appended fields (@t spliced in)
            b = bytes.fromhex(rec["hex"])
            v = s = i = 0
            while True:
                c = b[i]
                i += 1
                v |= (c & 0x7F) << s
                s += 7
                if c < 0x80:
                    break
            if v != len(b) - i:
                errs.append("Bloblang parity: flow %d: varint prefix %d != body %d"
                            % (n, v, len(b) - i))
            n += 1
        if n != 12:
            errs.append("Bloblang parity: expected 12 records (3 ticks x 4), got %d" % n)


def main():
    errs = []
    for t in (t_pool_golden, t_sampler_pmf, t_values, t_determinism, t_bloblang):
        t(errs)
    for e in errs:
        print("loadtest_gen: FAIL " + e)
    if errs:
        print("loadtest_gen: %d failure(s)" % len(errs))
        return 1
    print("loadtest_gen: ok (pool golden, pmf chi-square, value mappings, "
          "seed determinism, Bloblang parity)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
