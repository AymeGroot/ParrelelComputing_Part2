# Test Rapport

**Student:** Ayme Groot  
**Datum:** 2025-10-10

---

## Test 1

**Setup:**
- 1 gebouw
- 1 rental agent
- 1 client

**Test:**
Alle opties langs gegaan (list buildings, reserve, confirm, cancel)

**Resultaat:** ✅ Alles werkt

---

## Test 2

**Setup:**
- 2 gebouwen
- 2 rental agents
- 2 clients

**Test:**
Alle opties langs gegaan via beide clients

**Resultaat:** ✅ Werkt
- Requests worden gelijk verdeeld over de agents
- Krijgt lijst van alle gebouwen

---

## Test 3

**Setup:**
Start met 1 van alles, daarna op random tijdstippen meerdere instances toegevoegd:
- Meerdere office instances
- Meerdere rental agent instances
- Meerdere client instances

**Resultaat:** ✅ Werkt
- Geen errors
- Gebouwen lijst wordt geüpdatet bij nieuwe aanvraag
- Requests worden verdeeld

---

## Test 4

**Setup:**
- Geen gebouwen
- 1 agent
- 1 client

**Resultaat:** ✅ Werkt
- Niks gebeurt want er is geen gebouw
- Geen crash