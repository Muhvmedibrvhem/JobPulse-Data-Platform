"""Keywords for recognising tech job titles on Wuzzuf.

How matching works (see is_tech_title):
- Case does not matter: "PYTHON", "Python" and "python" are the same.
- Hyphens, dots, slashes and brackets count as spaces, and the space inside a
  keyword is optional, so "front end", "front-end" and "Frontend" all match "front end".
- Whole words only: "it" matches "IT Support" but not "Audit" or "Credit".
- A trailing "s" is allowed ("developers", "testers").
- Arabic keywords match as plain text (Arabic words carry attached prefixes like "ال").

Write keywords in lowercase with plain spaces ("node js", "dot net", "ci cd").
Edit the lists freely: add a name that is missing, delete one that gives you noise.
"""
import re

SOFTWARE = [
    "software", "programmer",
    "front end", "back end", "full stack",
    "web developer", "web designer", "web programmer", "web engineer", "webmaster",
    "mobile developer", "mobile engineer", "mobile app", "mobile application",
    "app developer", "application developer", "api developer",
    "android", "ios", "flutter", "react native", "react", "angular", "vue", "next js", "node js",
    "javascript", "typescript", "python", "java", "php", "golang", "go developer",
    "ruby on rails", "ruby developer", "kotlin", "swift developer", "c++", "c#",
    "dot net", "asp net", "net developer", "laravel", "django", "spring boot",
    "wordpress", "shopify", "magento", "microservices",
    "blockchain", "web3", "solidity",
    "game developer", "game programmer", "unity developer", "unreal",
    "embedded", "firmware", "iot", "fpga", "vlsi", "verilog",
    "rpa", "uipath", "low code",
]

DATA_AI = [
    "data analyst", "data analytics", "data analysis", "data science", "data scientist",
    "data engineer", "data engineering", "data architect", "data modeler", "data warehouse",
    "big data", "hadoop", "etl", "sql", "analytics engineer",
    "database administrator", "database developer", "database engineer", "dba",
    "bi developer", "bi analyst", "bi engineer", "bi specialist", "business intelligence",
    "power bi", "tableau", "looker",
    "machine learning", "deep learning", "artificial intelligence",
    "ai engineer", "ai developer", "ai specialist", "ai researcher", "ai scientist",
    "ml engineer", "mlops", "nlp", "computer vision", "generative ai", "gen ai", "llm",
    "prompt engineer",
    "reporting analyst", "insights analyst", "analytics specialist", "data specialist",
    "database specialist", "database analyst",
    "ai data", "ai and data", "data and ai",
    "mis analyst", "mis specialist", "mis developer", "mis engineer", "information systems",
]

QA_TESTING = [
    "software tester", "software testing", "software qa", "qa automation", "qa tester",
    "automation tester", "test automation", "sdet", "manual tester", "performance tester",
    "penetration tester", "pentester",
    "sqa", "software quality", "qa software", "mobile tester", "game tester",
]

DEVOPS_INFRA = [
    "devops", "devsecops", "site reliability", "sre",
    "cloud engineer", "cloud architect", "cloud administrator", "cloud specialist",
    "aws", "azure", "gcp", "google cloud", "kubernetes", "docker", "terraform", "ansible",
    "jenkins", "ci cd", "linux", "unix", "windows server",
    "system administrator", "systems administrator", "sysadmin",
    "network engineer", "network administrator", "network specialist", "network security",
    "noc", "ccna", "ccnp", "cisco", "fortinet", "firewall", "vmware", "virtualization",
    "data center", "datacenter", "help desk", "helpdesk", "service desk",
    "network infrastructure", "it infrastructure", "infrastructure engineer",
    "it support", "desktop support", "software support",
]

SECURITY = [
    "cyber", "cyber security", "information security", "infosec", "application security",
    "appsec", "soc analyst", "ethical hacker", "vulnerability", "malware",
    "threat analyst", "red team", "blue team",
]

IT_GENERAL = [
    "it", "ict", "information technology", "cto",
    "solution architect", "solutions architect", "enterprise architect", "technical architect",
    "system analyst", "systems analyst",
    "erp developer", "erp consultant", "erpnext", "odoo", "sap abap", "sap developer", "sap basis",
    "salesforce", "servicenow", "dynamics 365", "d365", "oracle developer", "oracle dba",
    "scrum master",
    "technical project manager", "software project manager", "it project manager",
    "technical program manager", "technical product manager",
    # pre-sales engineers (technical role); plain "pre sales" is in BORDERLINE
    "presales engineer", "pre sales engineer", "presales consultant", "pre sales consultant",
    "solutions engineer", "solution engineer",
]

# Graphic / motion / 3D roles (these jobs are usually filed under Creative/Design/Art)
CREATIVE = [
    "graphic designer", "graphic design", "brand designer", "visual designer",
    "motion graphics", "motion graphic", "motion designer", "animator", "animation",
    "3d artist", "3d modeler", "3d designer", "game artist", "multimedia",
]

UI_UX = [
    "ux", "ui ux", "ui designer", "ui developer", "ux designer", "ux researcher",
    "product designer", "user experience", "user interface", "interaction designer",
]

ARABIC = [
    "مبرمج", "مطور برمجيات", "مطور ويب", "مطور تطبيقات", "مهندس برمجيات",
    "محلل بيانات", "عالم بيانات", "امن المعلومات", "مهندس شبكات", "قواعد بيانات",
    "تكنولوجيا المعلومات", "مصمم واجهات",
]

TECH_KEYWORDS = (SOFTWARE + DATA_AI + QA_TESTING + DEVOPS_INFRA
                 + SECURITY + IT_GENERAL + UI_UX + CREATIVE + ARABIC)

# Tech-adjacent: noisy, so they only count when include_borderline=True
BORDERLINE_KEYWORDS = [
    "business analyst", "product manager", "product owner",
    "agile coach", "technical lead", "tech lead", "engineering manager",
    "erp", "sap", "oracle", "crm", "digital transformation", "technology",
    "system engineer", "systems engineer", "technical consultant", "technical writer",
    "pre sales", "presales", "robotics",
    "telecom", "telecommunications", "rf engineer", "ran engineer", "core network",
    "transmission engineer", "5g", "lte",
    "دعم فني",
    # added: common entry-level tech titles that are ambiguous outside software
    "developer",
    "qa engineer", "qa specialist", "qa analyst", "qa lead", "quality assurance engineer",
    "quality assurance specialist", "test engineer", "testing engineer",
    "application support", "implementation engineer", "implementation specialist",
    "solution consultant", "solutions consultant", "functional consultant", "technical project",
    "delivery manager", "cloud support", "it consultant",
]

# A title containing any of these is rejected even if a keyword matched
EXCLUDE_KEYWORDS = ["recruiter", "recruitment", "talent acquisition", "business developer",
                    # "developer" is a borderline keyword, so cut the non-software ones
                    "real estate", "property developer", "land developer", "sales developer",
                    "product developer", "curriculum developer", "content developer",
                    "business development",
                    # not tech roles even when a tech word is in the title
                    "sales", "account manager", "accountant", "accounting", "marketing",
                    "mechanical", "structural", "civil", "electrical", "pump", "appliance", "hvac",
                    "technical office", "cto assistant", "animal"]
# Note: "technical support" / "support engineer" were removed from the keyword lists because most of those
# jobs are not IT (pumps, appliances, sales support). IT support is caught by "it support", "help desk",
# "application support", "desktop support" or by the IT/Software Development category.


def _normalize(text):
    t = (text or "").lower()
    t = re.sub(r"[أإآ]", "ا", t)                # Arabic letter variants
    t = t.replace("ى", "ي")
    t = re.sub(r"[^\w+#\s]|_", " ", t)           # punctuation -> space (keep + and #)
    return re.sub(r"\s+", " ", t).strip()


def _compile(words):
    patterns = []
    for w in words:
        w = _normalize(w)
        if re.search(r"[؀-ۿ]", w):
            patterns.append(re.escape(w))
        else:
            body = r"\s*".join(re.escape(p) for p in w.split(" "))
            patterns.append(r"(?<!\w)" + body + r"s?(?!\w)")
    return re.compile("|".join(patterns))


_TECH = _compile(TECH_KEYWORDS)
_BORDERLINE = _compile(BORDERLINE_KEYWORDS)
_EXCLUDE = _compile(EXCLUDE_KEYWORDS)


def is_excluded(title):
    """True if the title has an exclude word. Works for any job, also ones accepted by category.
    "Pre-Sales Engineer" is allowed (it is a technical role) while "Sales Engineer" is not."""
    t = re.sub(r"\bpre\s*sales\b", "presales", _normalize(title))
    return _EXCLUDE.search(t) is not None


def matched_keyword(title, include_borderline=False):
    """Return the keyword text that made the title count as tech, or None."""
    t = _normalize(title)
    if is_excluded(title):
        return None
    m = _TECH.search(t)
    if not m and include_borderline:
        m = _BORDERLINE.search(t)
    return m.group(0) if m else None


def is_tech_title(title, include_borderline=False):
    return matched_keyword(title, include_borderline) is not None


if __name__ == "__main__":
    for t in ["Front-End Developer (React)", "Accountant", "IT Help Desk Specialist"]:
        print(t, "->", matched_keyword(t))
