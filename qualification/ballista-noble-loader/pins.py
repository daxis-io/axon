import re

BASE = "804f9ebab8ceafe6f5b94897825ee62b167ff881"
SOURCE_HEAD = "b34ae81a090e24e95ed9495ab94a6c763273190f"
SOURCE_RUN = 50558697070
ARTIFACT_ID = 17337754911
ARTIFACT_NAME = "ballista-axon-joined-elf-50558697070-1"
LABEL_PREFIX = "nls-"
INDEX = "168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391"
ELF_READELF = "799d4e9dfb9fa24c9b4352aeb61ba7096600caf48370272b2c0fe549e9207731"
MANIFEST = (424, "b7521181b30c566b297c6b60a0a59124213353c05552c67c76285ffef2866486")
CONFIG = (2052, "c847a562cd51fccc7a4a756c7afe6fba01e5249a7c8d611e7501137f4bcbb7bd")
LAYER = (29793821, "245c91b0e5fdf53496508e0512203aedfb2d8e88a84e17c78745832cfec9fa71")
DIFF = (80717312, "2dbe8c98febd7694a110964da523db76d0540c7a6477b38c2f25122d81b5b24a")
ZIP = (83085198, "23d1ebe422f98289619edb5ba69f945f7bdb3279425c2d7abc22a7b6e881c518")
XZ = "29002bda7059e039f7320d103dc542302fc5ebd55f521f2788cdfc1f2f266ee8"
ELF = (586650608, "881844a108b0148ce42f47b590462a7cd0676d73ea6deec5ff11a925945947fc")
SOURCE_BUILD = {"axon_reviewed_head": SOURCE_HEAD, "review_trigger_label": "baw-" + SOURCE_HEAD,
                "executable_sha256": ELF[1]}
REPO = "daxis-io/axon"
REPO_ID = 1187496542
BRANCH = "qualification/ballista-noble-loader-once"
MIB = 1024 * 1024
MIN_FREE = 4 * 1024 * MIB
XZ_MAX = 100 * MIB


def unit_for(stage):
    """Bind the unit name to the exact root-owned mktemp basename, including case."""
    match = re.fullmatch(r"/var/tmp/axon-noble\.([A-Za-z0-9]{8})", str(stage))
    return "axon-noble-" + match[1] + ".service" if match else None
