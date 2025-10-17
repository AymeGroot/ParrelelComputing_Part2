# Verslag Opdracht 2: Meeting Room Reserveringssysteem

**Student:** Ayme Groot  
**LeerlingNummer:** 563995
---

## 1. Hoe heb ik het aangepakt?

Voor deze opdracht moest ik een **gedistribueerd systeem** maken met RabbitMQ. Het idee is dat meerdere gebruikers tegelijk vergaderruimtes kunnen reserveren in verschillende gebouwen, zonder dat het crasht of dat er dubbele boekingen ontstaan.

**De drie hoofdonderdelen zijn:**

- **Client**: Dit is de gebruiker die gebouwen kan opvragen en kamers kan reserveren, bevestigen of annuleren
- **Agent**: Dit is het tussenstuk dat requests van clients naar de juiste buildings stuurt
- **Building**: Dit vertegenwoordigt een gebouw met een aantal vergaderruimtes

### Waarom heb ik het zo ontworpen?

**1. Fanout registratie**  
Buildings sturen elke 5 seconden een bericht naar alle agents via een fanout exchange. Hierdoor weten alle agents altijd welke buildings er zijn, ook als er nieuwe agents bijkomen of crashen.

**2. Round-robin verdeling**  
Alle agents luisteren naar dezelfde queue. RabbitMQ verdeelt dan automatisch de requests eerlijk over alle agents. Dit zorgt ervoor dat als ik 3 agents draai, request 1 naar agent 1 gaat, request 2 naar agent 2, etc.

**3. Embedded routing**  
Ik heb de reservationId zo gemaakt dat er meteen in staat naar welk building het moet: `uuid:buildingQueue`. Hierdoor hoeft de agent niet bij te houden welke reservering bij welk building hoort - het staat gewoon in het ID zelf. Dit scheelt een hoop extra code.

**4. Twee-stappen reservering**
Je moet eerst een kamer reserveren (PENDING) en daarna bevestigen (CONFIRMED).

**5. Thread safety (geen dubbele boekingen!)**  
Ik gebruik `synchronized` blocks bij het checken van de capaciteit. Anders zou het volgende kunnen gebeuren:
- Client 1 checkt: Er is 1 kamer vrij
- Client 2 checkt: Er is 1 kamer vrij
- Beiden boeken → -1 kamers beschikbaar

Met synchronization gebeurt dit niet.

---

## 2. Hoe werkt het?

### 2.1 Communicatie Overzicht

Ik gebruik 3 exchanges in RabbitMQ:

| Exchange | Type | Doel |
|----------|------|------|
| `CLIENT_AGENT_EXCHANGE` | direct | Client ↔ Agent communicatie |
| `BUILDING_REG_EXCHANGE` | fanout | Building registratie broadcasts |
| `AGENT_BUILDING_EXCHANGE` | direct | Agent → Building requests |

Je ziet deze exchanges terug in alle diagrammen die ik heb gemaakt.

---

### 2.2 Wat gebeurt er precies?

#### 2.2.1 Building registreert zich

**Zie: Building Registration Diagram**

**Wat gebeurt er:**
```
Building → stuurt bericht naar alle agents (fanout, elke 5 sec)
  ↓
Agent 1 krijgt het (via round-robin)
  ↓
Agent 1 maakt een buildingId aan en slaat het op
  ↓
Agent 1 stuurt buildingId terug naar building
  ↓
Agent 1 stuurt update naar andere agents
  ↓
Agent 2 update ook zijn lijst
```

**Hoe het werkt :**

- **Stap 1-2**: Building doet `basicPublish` naar `BUILDING_REG_EXCHANGE` met lege routing key (= fanout = iedereen krijgt het)
- **Stap 3-4**: Agent 1 ontvangt het bericht en doet twee dingen:
    - Slaat building op in `buildingNameToId` map (bijv. Building-A → abc-123)
    - Slaat queue op in `buildingIdToQueue` map (bijv. abc-123 → "building-queue-A-xyz)
- **Stap 5-6**: Agent 1 stuurt een response terug: Je bent geregistreerd met ID abc-123
- **Stap 7-8**: Agent 1 broadcast naar andere agents via `AGENT_BROADCAST_EXCHANGE` zodat zij ook weten dat Building-A bestaat

**Belangrijke details:**

- Dit gebeurt **elke 5 seconden**. Als een agent crasht en weer opstart, krijgt hij binnen 5 seconden alle buildings weer
- De buildingQueue naam is uniek: `building-queue-Building-A-<random-UUID>`
- Als een building naam al bestaat, wordt het genegeerd (maar dit geeft nog geen error terug - zie later bij bewuste keuzes)

---

#### 2.2.2 Kamer reserveren

**Zie: Reserve Room Diagram**

**Wat gebeurt er:**
```
Client → Agent (zoek op welk building het is)
  ↓
Agent → Building (check hoeveel kamers er zijn)
  ↓
Building → maakt PENDING reservatie (capaciteit --)
  ↓
Agent → Client (hier is je reservationId)
```

**Stap voor stap:**

- **Stap 1-2**: Client stuurt request naar `AGENT_REQUEST_QUEUE` met: Ik wil 3 kamers in Building-A
- **Stap 3**: Een agent (via round-robin) pakt het op en doet een lookup:
    - Eerst: wat is het buildingId? → `buildingNameToId.get("Building-A")` → abc-123
    - Daarna: wat is de queue? → `buildingIdToQueue.get("abc-123")` → building-queue-A-xyz
- **Stap 4-5**: Agent stuurt request door naar building met extra info in de headers:
    - `clientReplyTo`: waar moet de response naartoe?
    - `buildingQueue`: welke building is dit?
- **Stap 6-7**: Building checkt capaciteit **binnen een synchronized block**:
    - Als `requested <= 0` → status = INVALID
    - Als `nrOfRooms < requested` → status = UNAVAILABLE
    - Anders → `nrOfRooms -= requested` en maak PENDING reservatie
- **Stap 8**: Building maakt een reservationId aan met het format: `<UUID>:<buildingQueue>`
    - Voorbeeld: `a3b5c7d9-...:building-queue-A-xyz`
    - Dit is de "slimme truc" - de buildingQueue zit in het ID!
- **Stap 9-10**: Building stuurt response terug naar agent (naar `AGENT_RESERVE_TEMP_QUEUE`)
- **Stap 11-12**: Agent haalt `clientReplyTo` uit de headers en stuurt de response door naar de client

**Voorbeeld:**

Stel Building-A heeft 10 kamers. Client vraagt 3 kamers:
- Voor reserve: `nrOfRooms = 10`
- Check: `10 >= 3` → OK!
- Na reserve: `nrOfRooms = 7`
- Status: PENDING (moet nog confirmed worden)

---

#### 2.2.3 Reservering bevestigen

**Zie: Confirm Reservation Diagram**

**Wat gebeurt er:**
```
Client → Agent (splits reservationId om building te vinden)
  ↓
Agent → Building
  ↓
Building → zet status van PENDING naar CONFIRMED
  ↓
Client → krijgt SUCCESS terug
```

**Stap voor stap:**

- **Stap 1-2**: Client stuurt: "Confirm reservationId abc-123:building-queue-A-xyz"
- **Stap 3**: Agent doet een split: `reservationId.split(":", 2)`
    - Deel 0 = UUID (abc-123)
    - Deel 1 = buildingQueue (building-queue-A-xyz)
    - Agent weet nu meteen naar welk building hij moet! (geen extra lookup nodig)
- **Stap 4-5**: Agent stuurt confirm door naar building met `clientReplyTo` in headers
- **Stap 6-7**: Building doet validaties (binnen synchronized block):
    - Bestaat de reservering? → check `reservations.get(reservationId)`
    - Is het jouw reservering? → check of `customerId` klopt
    - Is het al confirmed? → mag niet nog een keer
    - Is het gecancelled? → kan niet meer confirmen
    - Als alles OK: `reservation.setStatus(CONFIRMED)`
- **Stap 8-9**: Building stuurt response **direct** naar client (niet via agent!)

**Waarom is embedded routing handig?**

Zonder deze truc zou de agent een lijst moeten bijhouden van alle reserveringen en bij welk building ze horen. Nu staat het gewoon in het ID zelf. Minder code, minder fouten, sneller!

---

#### 2.2.4 Reservering annuleren

**Zie: Cancel Reservation Diagram**

**Wat gebeurt er:**
```
Client → Agent (splits reservationId)
  ↓
Agent → Building
  ↓
Building → zet status naar CANCELLED en geeft kamers terug
  ↓
Client → krijgt SUCCESS
```

**Stap voor stap:**

- **Stap 1-5**: Precies hetzelfde als bij confirm (zie hierboven)
- **Stap 6-7**: Building doet validaties + geeft capaciteit terug:
    - Bestaat de reservering?
    - Is het jouw reservering?
    - Is het al gecancelled? → kan niet twee keer
    - **Belangrijke check**: is het CONFIRMED? → dan **kan het NIET** geannuleerd worden! (business rule)
    - Als status PENDING is: `nrOfRooms += numberOfRooms` (geef kamers terug) en `status = CANCELLED`
- **Stap 8-9**: Response naar client

**Voorbeeld:**

Building had 7 kamers over. Client annuleert zijn reservering van 3 kamers:
- Voor cancel: `nrOfRooms = 7`
- Cancel: `nrOfRooms += 3`
- Na cancel: `nrOfRooms = 10` (terug naar origineel)

**Let op:** Als je al confirmed hebt, kan je NIET meer annuleren. Dit voorkomt dat ik allerlei refund logica moet maken.

---

#### 2.2.5 Lijst van buildings opvragen

**Zie: List Buildings Diagram**

**Wat gebeurt er:**
```
Client → Agent (geef me alle buildings)
  ↓
Agent → leest uit zijn cache
  ↓
Client → krijgt lijst met alle buildings
```

**Stap voor stap:**

- **Stap 1-2**: Client stuurt `GET_BUILDINGS` request naar `AGENT_REQUEST_QUEUE`
- **Stap 3**: Agent (via round-robin) pakt het op en loopt door zijn `buildingNameToId` map. Voor elke entry maakt hij een BuildingInfo object
- **Stap 4-5**: Agent stuurt de lijst terug naar `clientReplyTo` (de callback queue van de client)

**Hoe blijft de cache up-to-date?**

Zoals je ziet in het **Building Registration Diagram** (stap 7-8), krijgen alle agents updates via `AGENT_BROADCAST_EXCHANGE`. Dus als Building-B zich registreert bij Agent 1, stuurt Agent 1 een broadcast naar Agent 2 en Agent 3, zodat iedereen dezelfde lijst heeft.

---

### 2.3 Use Cases

Dit zijn de dingen die je kan doen met het systeem:

**Als Client kan je:**
- Lijst van buildings opvragen (zie List Buildings Diagram)
- Kamer reserveren (zie Reserve Room Diagram)
- Reservering bevestigen (zie Confirm Reservation Diagram)
- Reservering annuleren (zie Cancel Reservation Diagram)

**Als Building kan je:**
- Je registreren bij agents (zie Building Registration Diagram)
- Reserveringsverzoeken verwerken (zie Reserve Room Diagram, stap 6-8)
- Confirmations verwerken (zie Confirm Reservation Diagram, stap 6-7)
- Cancellations verwerken (zie Cancel Reservation Diagram, stap 6-7)

Alle diagrammen laten zien hoe dit precies werkt met messages.

---

## 3. Bewuste keuzes (en wat niet helemaal lukte)

### 3.1 Duplicate building namen (nog niet helemaal af)

**Wat ik wilde:**  
Als een building zich registreert met een naam die al bestaat, zou ik een foutmelding terug willen sturen: "Die naam bestaat al, kies een andere!"

**Wat er nu gebeurt:**  
De agent checkt wel of de naam al bestaat (zie Building Registration Diagram, stap 3): `if (buildingNameToId.containsKey(buildingName))`. Maar dan doet hij gewoon `return` zonder iets terug te sturen naar het building.

**Gevolg:**
- Het building krijgt geen feedback
- Het building blijft elke 5 seconden proberen (door de heartbeat)
- Maar het lukt nooit omdat de naam al bezet is
- Er gaat wel niks stuk (de duplicate wordt niet toegevoegd), maar het is niet netjes

**Wat beter zou zijn:**

Agent zou een response moeten sturen (zie diagram stap 5-6): `ActionResult(success=false, "Building naam bestaat al")`. Dan zou het building kunnen stoppen met proberen.

---

### 3.2 Waarom elke 5 seconden registreren?

**Keuze:** Buildings sturen elke 5 seconden een registratie bericht.

**Zie: Building Registration Diagram** - de hele flow herhaalt zich constant

**Waarom ik dit heb gedaan:**

1. **Als een agent crasht**: Stel agent 1 crasht. Als hij weer opstart heeft hij een lege cache. Maar binnen 5 seconden krijgt hij alle buildings weer via de fanout broadcasts. Hij hoeft niet handmatig te vragen "welke buildings zijn er?"

2. **Als een building later start**: Stel ik start eerst 2 agents, en pas later een building. Dan mist die building de eerste agents. Maar door de heartbeat registreert hij zich elke 5 seconden, dus de agents krijgen hem alsnog.

**Nadelen:**

- Extra network traffic (elke 5 sec per building stuurt een bericht)
- Tijdelijke inconsistentie: als een nieuw building start duurt het max 5 seconden voordat alle agents het weten

**Implementatie:**

In de `live()` methode van Building:
```
while (true) {
    // Stuur registratie
    channel.basicPublish(BUILDING_REG_EXCHANGE, "", props, body);
    Thread.sleep(5000); // Wacht 5 seconden
}
```

---

### 3.3 CONFIRMED reserveringen kan je niet meer annuleren

**Keuze:** Als je een reservering confirmed hebt, kan je hem niet meer cancellen.

**Zie: Cancel Reservation Diagram, stap 6** - er is een check: `if (status == CONFIRMED) → error`

**Waarom:**

1. **Business logica**: In het echt zou je ook niet zomaar een bevestigde afspraak kunnen annuleren zonder consequenties
2. **Makkelijker**: Ik hoef geen refund logica te maken of boetes te berekenen
3. **Capacity planning**: Het building kan ervan uitgaan dat confirmed bookings echt doorgaan

**Status overgangen:**
- PENDING → CONFIRMED  (via confirm)
- PENDING → CANCELLED  (via cancel)
- CONFIRMED → CANCELLED  (niet toegestaan)

**Implementatie:**

In `handleCancelReservation`:
```
if (reservation.getStatus() == CONFIRMED) {
    return ActionResult(false, "Cannot cancel confirmed reservation");
}
```

---

### 3.4 buildingQueue in reservationId

**Keuze:** ReservationId is `UUID:buildingQueue` in plaats van alleen een UUID.

**Zie: Reserve Room Diagram (stap 8)** - building maakt het ID aan  
**Zie: Confirm/Cancel Diagrams (stap 3)** - agent doet een split

**Waarom dit handig is:**

Zonder deze truc zou ik dit moeten doen:
1. Client: Confirm abc-123
2. Agent: Welke building hoort bij abc-123?
3. Agent moet dit opzoeken in een database of cache: `reservationId → buildingQueue`
4. Agent: ok, buildingQueue = building-queue-A-xyz
5. Agent stuurt confirm door

Met de truc:
1. Client: "Confirm abc-123:building-queue-A-xyz"
2. Agent: split op `:` → deel 1 = buildingQueue
3. Agent stuurt meteen door naar building-queue-A-xyz
4. Klaar!

**Voordelen:**
- Agent hoeft geen extra mapping bij te houden
- Schaalbaarder (nieuwe agents hoeven geen oude data op te halen)

**Code:**

Building maakt het aan: `String reservationId = UUID.randomUUID() + ":" + buildingQueue`

Agent extract het: `String buildingQueue = reservationId.split(":", 2)[1]`

---

### 3.5 Multi-hop routing met headers

**Keuze:** Ik gebruik AMQP headers om `clientReplyTo` door te geven.

**Zie: Reserve Room Diagram (stap 4-5 en stap 11-12)**

**Het probleem:**

Bij reserveren gaat het bericht via:
```
Client → Agent → Building → Agent → Client
```

Het building moet weten waar de response naartoe moet, maar het kent de client niet direct. Alleen de agent weet dat.

**De oplossing:**

Agent stopt `clientReplyTo` in de headers van het bericht naar building:
```
headers = {
    "clientReplyTo": "callback-queue-xyz",
    "buildingQueue": "building-queue-A"
}
```

Building stuurt response terug naar agent met dezelfde headers. Agent leest `clientReplyTo` uit de headers en weet nu waar hij naartoe moet sturen.

**Waarom headers en niet in de body?**

- **Schone scheiding**: Routing info staat apart van business data (wat is de reservering)
- **Flexibel**: Ik kan makkelijk extra info toevoegen zonder de body aan te passen

**Code:**

Agent zet headers: `Map.of("clientReplyTo", replyTo, "buildingQueue", buildingQueue)`

Agent leest headers: `String clientReplyTo = headers.get("clientReplyTo").toString()`

---

### 3.6 Thread safety 

**Keuze:** Alle capacity checks gebeuren binnen `synchronized (roomLock) { ... }` blocks.

**Zie: Reserve Room Diagram (stap 6-7)** en **Cancel Reservation Diagram (stap 6-7)**

**Waarom is dit nodig?**

Stel dit scenario zonder synchronization:
```
Building heeft 1 kamer over

Thread 1 (Client A): Check → 1 >= 1? JA
Thread 2 (Client B): Check → 1 >= 1? JA  (tegelijkertijd!)
Thread 1: nrOfRooms = 0, reservering gemaakt
Thread 2: nrOfRooms = -1, reservering gemaakt  X  OVERBOOKING!
```

Met `synchronized`:
```
Thread 1: Lock pakken → Check → Update → Lock loslaten
Thread 2: Wacht... → Lock pakken → Check (nrOfRooms = 0) → UNAVAILABLE 
```

**Implementatie:**

In Building class:
```
private final Object roomLock = new Object();

synchronized (roomLock) {
    // Check capacity
    if (nrOfRooms >= requested) {
        nrOfRooms -= requested;
        // Maak reservering
    }
}
```

Alle capacity operaties (reserve: --, cancel: ++) gebeuren binnen dit block.

---
### 4.1 Wat ging goed en wat viel op

**Wat goed ging:**

- **Diagrammen kloppen**: Alles werkte precies zoals ik het had ontworpen in de sequence diagrams
- **Embedded routing**: De reservationId split werkte foutloos, scheelt veel code
- **Cache sync**: Alle agents hadden altijd dezelfde lijst door de fanout broadcasts
- **Thread safety**: Geen overbooking bij gelijktijdige requests
- **Load balancing**: RabbitMQ verdeelde automatisch het werk

**Wat opviel:**

- Heartbeat duurt max 5 seconden: als je net een building start zie je hem niet meteen (maar dat is zoals ontworpen)
- Duplicate namen geven geen error (zie sectie 3.1 - moet ik nog fixen)
- CONFIRMED cancellen werkt zoals bedoeld (wordt geblokkeerd)

**Console voorbeelden:**

Bij registratie: `[Agent] ✓ Registered 'Building-A' as abc-123`  
Bij reserve: `[Building] ✓ Reserved 3 rooms, ID: a3b5...:building-queue-A-xyz`  
Bij confirm: `[Building] ✓ Confirmed: a3b5...:building-queue-A-xyz`  
Bij cancel CONFIRMED: `[Building] ✗ Cannot cancel confirmed reservation`

---