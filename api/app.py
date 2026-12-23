from fastapi import FastAPI

app = FastAPI(title = "Warehouse Product Catalogue API")

PRODUCTS = [
    # Electronics & Packaging
    {"product_id":"PRD-101","product_name":"Industrial Barcode Scanner","category":"Electronics","unit_weight_kg": 0.45},
    {"product_id":"PRD-106","product_name":"RFID Handheld Terminal","category":"Electronics","unit_weight_kg":0.65},
    {"product_id":"PRD-110","product_name":"LED Warehouse Floodlight","category":"Electronics","unit_weight_kg":3.75},
    {"product_id":"PRD-111","product_name":"Thermal Barcode Printer","category":"Electronics","unit_weight_kg":4.20},
    {"product_id":"PRD-112","product_name":"Industrial Rugged Tablet","category":"Electronics","unit_weight_kg":1.15},
    
    {"product_id":"PRD-102","product_name":"Heavy-Duty Pallet Wrap Roll","category":"Packaging","unit_weight_kg":3.20},
    {"product_id":"PRD-104","product_name":"Thermal Shipping Labels (1000pk)","category":"Packaging","unit_weight_kg":1.10},
    {"product_id":"PRD-113","product_name":"Corrugated Shipping Boxes (25pk)","category":"Packaging","unit_weight_kg":9.50},
    {"product_id":"PRD-114","product_name":"Acrylic Packing Tape (36pk)","category":"Packaging","unit_weight_kg":5.40},
    {"product_id":"PRD-115","product_name":"Bubble Wrap Dispenser Roll","category":"Packaging","unit_weight_kg":4.80},

    # Hardware & Cold Storage
    {"product_id":"PRD-103","product_name":"Hydraulic Floor Jack","category":"Hardware","unit_weight_kg":18.50},
    {"product_id":"PRD-105","product_name":"Cordless Impact Wrench","category":"Hardware","unit_weight_kg":2.80},
    {"product_id":"PRD-109","product_name":"Steel Strapping Coil","category":"Hardware","unit_weight_kg":12.00},
    {"product_id":"PRD-116","product_name":"Heavy-Duty Anchoring Bolt Kit","category":"Hardware","unit_weight_kg": 6.30},
    {"product_id":"PRD-117","product_name":"Ratchet Tie-Down Strap Set (4pk)","category":"Hardware","unit_weight_kg":4.10},
    
    {"product_id":"PRD-107","product_name":"Insulated Cold-Chain Box","category":"Cold Storage","unit_weight_kg":4.50},
    {"product_id":"PRD-108","product_name":"Digital Temperature Logger","category":"Cold Storage","unit_weight_kg":0.25},
    {"product_id":"PRD-118","product_name":"Reusable Gel Ice Packs (12pk)","category":"Cold Storage","unit_weight_kg":6.00},
    {"product_id":"PRD-119","product_name":"Insulated Pallet Thermal Blanket","category":"Cold Storage","unit_weight_kg":8.20},
    {"product_id":"PRD-120","product_name":"Freezer Strip Curtain Kit","category":"Cold Storage","unit_weight_kg":14.50},
    
    # Safety & PPE and Material Handling
    {"product_id":"PRD-121","product_name":"Steel-Toe Safety Boots","category":"Safety & PPE","unit_weight_kg": 1.60},
    {"product_id":"PRD-122","product_name":"High-Visibility Safety Vest (10pk)","category":"Safety & PPE","unit_weight_kg":1.40},
    {"product_id":"PRD-123","product_name":"Industrial Hard Hat","category":"Safety & PPE","unit_weight_kg":0.42},
    {"product_id":"PRD-124","product_name":"Cut-Resistant Work Gloves (12pk)","category":"Safety & PPE","unit_weight_kg":0.95},
    {"product_id":"PRD-125","product_name":"Industrial First Aid Cabinet","category":"Safety & PPE","unit_weight_kg":3.80},
    
    {"product_id":"PRD-126","product_name":"Manual Pallet Jack","category":"Material Handling","unit_weight_kg":68.00},
    {"product_id":"PRD-127","product_name":"Folding Hand Truck Dolly","category":"Material Handling","unit_weight_kg":11.40},
    {"product_id":"PRD-128","product_name":"Heavy-Duty Steel Platform Cart","category":"Material Handling","unit_weight_kg":24.50},
    {"product_id":"PRD-129","product_name":"Stackable Plastic Storage Tote (6pk)","category":"Material Handling","unit_weight_kg":7.80},
    {"product_id":"PRD-130","product_name":"Industrial Boltless Shelving Unit","category":"Material Handling","unit_weight_kg":36.00},
    
    # Electrical & Maintenance and Janitorial & Facility 
    {"product_id":"PRD-131","product_name":"Heavy-Duty Extension Cord Reel (30m)","category":"Electrical & Maintenance","unit_weight_kg": 5.20},
    {"product_id":"PRD-132","product_name":"Backup UPS Battery Unit","category":"Electrical & Maintenance","unit_weight_kg":9.80},
    {"product_id":"PRD-133","product_name":"Digital Clamp Multimeter","category":"Electrical & Maintenance","unit_weight_kg":0.38},
    {"product_id":"PRD-134","product_name":"Industrial Floor Scrubber Pad Set (5pk)","category":"Electrical & Maintenance","unit_weight_kg":1.90},
    {"product_id":"PRD-135","product_name":"Commercial Spill Containment Kit","category":"Electrical & Maintenance","unit_weight_kg":13.60},
    
    {"product_id":"PRD-136","product_name":"Industrial Degreaser Drum (20L)","category":"Janitorial & Facility","unit_weight_kg":21.50},
    {"product_id":"PRD-137","product_name":"Heavy-Duty Drum Trash Liners (100ct)","category":"Janitorial & Facility","unit_weight_kg":4.30},
    {"product_id":"PRD-138","product_name":"Microfiber Mop & Bucket System","category":"Janitorial & Facility","unit_weight_kg":6.10},
    {"product_id":"PRD-139","product_name":"Hand Sanitizer Dispenser Refill (4pk)","category":"Janitorial & Facility","unit_weight_kg": 5.00},
    {"product_id":"PRD-140","product_name":"Absorbent Oil Spill Pads (100pk)","category":"Janitorial & Facility","unit_weight_kg":7.20},
]

@app.get("/health")
def health():
    return {"status":"ok"}

@app.get("/api/products")
def get_products():
    return {"products":PRODUCTS, "count": len(PRODUCTS)}