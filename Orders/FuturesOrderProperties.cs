using QuantConnect.Interfaces;
using QuantConnect.Orders;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Orders
{
    /// <summary>
    /// Positions-Seite, die die Strategie einer Futures-Order mitgibt. Bewusst ein eigener Enum und
    /// nicht der der Exchange-Bibliotheken (CryptoExchange.Net/JKorf) - die Strategie soll davon
    /// nichts wissen muessen.
    /// </summary>
    public enum FuturesPositionSide
    {
        Long,
        Short
    }

    /// <summary>
    /// Gemeinsame Basis fuer Futures-Order-Properties. Traegt die Absicht der Strategie, auf welcher
    /// Positions-Seite die Order wirkt (relevant im Hedge-Modus). Ohne Angabe gilt im Hedge-Modus Long.
    /// Im One-Way-Modus (IsHedgeMode == false) wird die Seite ignoriert; Short wird dort abgelehnt.
    /// </summary>
    public class FuturesOrderProperties : OrderProperties
    {
        /// <summary>
        /// Positions-Seite der Order. null = nicht angegeben (Hedge-Modus: Long).
        /// </summary>
        public FuturesPositionSide? PositionSide { get; set; }

        /// <summary>
        /// Order als Post-Only (Maker-only) platzieren. Default false = bisheriges Verhalten.
        /// Alle Exchanges: Hyperliquid per TimeInForce.PostOnly (ALO), die uebrigen per Shared-Ordertyp
        /// LimitMaker, sofern der Shared-Client ihn fuer Futures unterstuetzt (sonst wird die Order
        /// abgelehnt - fail-closed, kein stilles Umwandeln in eine taker-faehige Order). Wirkt nur auf Limit-Orders, Market-Orders bleiben unveraendert.
        /// Hinweis: Chase-Reprices laufen ueber Modify (GTC); Hyperliquid wandelt diese serverseitig in ALO um.
        /// </summary>
        public bool PostOnly { get; set; } = false;

        /// <summary>
        /// Nur zusammen mit <see cref="PostOnly"/>: Wird die Post-Only-Order von der Exchange abgelehnt,
        /// weil sie sofort matchen wuerde, sendet die Brokerage dieselbe Order (Menge/ClientOrderId) einmalig als normale
        /// GTC-Limit-Order mit NEUEM, passivem Preis aus der aktuellen BBO (wie der initiale Chase-Preis,
        /// mit Cross-Guard). KEINE Maker-Garantie: bewegt sich das Buch bis zum Exchange-Eingang, kann auch
        /// der GTC-Preis kreuzen und als Taker ausgefuehrt werden (Market-Orders werden nie gesendet).
        /// Fuer striktes Maker-only FallbackToPassiveGtc nicht setzen. Ohne gueltigen Quote kein Fallback. Andere
        /// Fehler (Netzwerk, Margin, ...) loesen KEINEN Fallback aus. Default false = Ablehnung bleibt Ablehnung.
        /// Garantiert keinen Fill.
        /// </summary>
        public bool FallbackToPassiveGtc { get; set; } = false;

        public override IOrderProperties Clone() => (FuturesOrderProperties)MemberwiseClone();
    }
}
