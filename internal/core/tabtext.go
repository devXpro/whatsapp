package core

import "strings"

// texts are the words of the tab and of the pairing form in one language. The tab speaks English and Russian, the
// languages of the manifest; any other language of the hub gets English, which the contract allows.
type texts struct {
	notPaired, notPairedSub                    string
	pairing, pairingSub                        string // pairingSub: %s the code's expiry
	connecting, connected, connectedSub        string // connectedSub: %s since
	syncing                                    string
	warmUp                                     string // %s: when sending opens
	loggedOut, loggedOutSub                    string
	banned, bannedUntil, bannedUnknown         string // bannedUntil: %s
	outdated, outdatedSub                      string
	failing, failingSub                        string
	unreachable, unreachableSub                string
	badgeOn, badgeOff, badgeWait, badgeProblem string
	footer                                     string // %d: the cap of sends in 24 hours

	connect, newCode, disconnect, cancel string
	confirmDisconnect                    string
	toastDisconnected, toastCode         string // toastCode: %s the code

	pageAbout, pageCode, pageSteps, pageFacts string
	about                                     string
	steps                                     []string
	factSince, factLinked, factSending        string
	factSent, factExpires, factUntil          string
	factNumber, numberTail                    string // numberTail: %s the last digits
	sendingOn, sentOf                         string // sendingOn: words; sentOf: %d of %d

	attention, attentionSub, copyCode string // attention: %s the code

	updateApp, gone, notOffered, busyPairing   string
	noPhone, badPhone, alreadyPaired           string
	tryLater, pairBanned, pairOutdated, pairRL string
	failed                                     string
}

var english = texts{
	notPaired: "Not connected", notPairedSub: "Link your WhatsApp to read and send it through your assistant.",
	pairing: "Type the code on your phone", pairingSub: "The code works until %s.",
	connecting: "Connecting…", connected: "Connected", connectedSub: "Since %s.",
	syncing:   "The phone's history is still arriving.",
	warmUp:    "Sending opens %s: nothing is sent in the first 24 hours after linking.",
	loggedOut: "Unlinked", loggedOutSub: "The phone unlinked this device, or it was offline for 14 days. " +
		"Connect again.",
	banned: "Restricted by WhatsApp", bannedUntil: "Until %s. Nothing is sent meanwhile.",
	bannedUnknown: "WhatsApp did not say until when. Nothing is sent meanwhile.",
	outdated:      "Needs an update", outdatedSub: "WhatsApp refuses this version; the hub's admin has to update it.",
	failing: "Not working", failingSub: "The module keeps failing and tries again by itself.",
	unreachable: "Not reachable", unreachableSub: "WhatsApp on the hub is restarting. Pull to refresh in a minute.",
	badgeOn: "on", badgeOff: "off", badgeWait: "waiting", badgeProblem: "problem",
	footer: "Only you see your chats. Messages are kept here for 180 days, encrypted. Your assistant sends only " +
		"what you said yes to, into chats you already have, at most %d messages in 24 hours.",
	connect: "Connect", newCode: "New code", disconnect: "Disconnect", cancel: "Cancel",
	confirmDisconnect: "Disconnect WhatsApp? The device is unlinked and everything kept here is deleted.",
	toastDisconnected: "WhatsApp disconnected", toastCode: "Code %s: type it in WhatsApp on your phone",
	pageAbout: "About", pageCode: "Your code", pageSteps: "On your phone", pageFacts: "Details",
	about: "The hub links your WhatsApp as a device (Chrome) and keeps it connected, so your assistant can read " +
		"your chats and send what you said yes to. WhatsApp may restrict accounts of unofficial apps.",
	steps: []string{"Open WhatsApp.", "Tap Settings (or ⋮), then Linked devices.", "Tap Link a device.",
		"Tap Link with phone number instead.", "Type the code shown here."},
	factSince: "Connected since", factLinked: "Linked", factSending: "Sending", factSent: "Sent in 24 hours",
	factExpires: "Code works until", factUntil: "Restricted until",
	factNumber: "Number", numberTail: "ends in %s",
	sendingOn: "on", sentOf: "%d of %d",
	attention:     "Type %s in WhatsApp on your phone",
	attentionSub:  "WhatsApp → Linked devices → Link a device → Link with phone number instead",
	copyCode:      "Copy code",
	updateApp:     "Update the Family Hub app to use this button.",
	gone:          "This has changed. Pull to refresh.",
	notOffered:    "This cannot be done now. Pull to refresh.",
	busyPairing:   "Too many codes were asked for in the last hour. Try again later.",
	noPhone:       "Type the number of your WhatsApp phone.",
	badPhone:      "Type the number with + and the country code, e.g. +44 7700 900 000.",
	alreadyPaired: "Your WhatsApp is already connected.",
	tryLater:      "WhatsApp is not reachable on the hub right now. Try again in a minute.",
	pairBanned:    "WhatsApp has restricted this account for now. Try again later.",
	pairOutdated:  "WhatsApp refuses this version of the module; the hub's admin has to update it.",
	pairRL:        "WhatsApp asks to wait before another code. Try again later.",
	failed:        "Something went wrong. Try again.",
}

var russian = texts{
	notPaired: "Не подключено", notPairedSub: "Подключите WhatsApp, чтобы читать и отправлять через ассистента.",
	pairing: "Введите код на телефоне", pairingSub: "Код действует до %s.",
	connecting: "Подключение…", connected: "Подключено", connectedSub: "С %s.",
	syncing:   "История с телефона ещё подтягивается.",
	warmUp:    "Отправка откроется %s: первые 24 часа после подключения ничего не отправляется.",
	loggedOut: "Отключено", loggedOutSub: "Телефон отвязал это устройство, или оно было офлайн 14 дней. " +
		"Подключите снова.",
	banned: "Ограничено WhatsApp", bannedUntil: "До %s. Пока ничего не отправляется.",
	bannedUnknown: "WhatsApp не сказал, до какого времени. Пока ничего не отправляется.",
	outdated:      "Нужно обновление", outdatedSub: "WhatsApp не принимает эту версию; админ хаба должен её обновить.",
	failing: "Не работает", failingSub: "Модуль падает и сам пробует снова.",
	unreachable: "Недоступно", unreachableSub: "WhatsApp на хабе перезапускается. Обновите через минуту.",
	badgeOn: "вкл", badgeOff: "выкл", badgeWait: "ждёт", badgeProblem: "проблема",
	footer: "Ваши чаты видите только вы. Сообщения хранятся здесь 180 дней, зашифрованными. Ассистент отправляет " +
		"только то, на что вы сказали «да», в уже существующие чаты, не больше %d сообщений за 24 часа.",
	connect: "Подключить", newCode: "Новый код", disconnect: "Отключить", cancel: "Отменить",
	confirmDisconnect: "Отключить WhatsApp? Устройство будет отвязано, всё сохранённое здесь удалится.",
	toastDisconnected: "WhatsApp отключён", toastCode: "Код %s: введите его в WhatsApp на телефоне",
	pageAbout: "О подключении", pageCode: "Ваш код", pageSteps: "На телефоне", pageFacts: "Подробности",
	about: "Хаб подключает ваш WhatsApp как устройство (Chrome) и держит его онлайн, чтобы ассистент читал ваши " +
		"чаты и отправлял то, на что вы сказали «да». WhatsApp может ограничить аккаунты неофициальных приложений.",
	steps: []string{"Откройте WhatsApp.", "Нажмите Настройки (или ⋮), затем Связанные устройства.",
		"Нажмите Привязка устройства.", "Нажмите Связать по номеру телефона.", "Введите код, показанный здесь."},
	factSince: "Подключено с", factLinked: "Привязано", factSending: "Отправка", factSent: "Отправлено за 24 часа",
	factExpires: "Код действует до", factUntil: "Ограничено до",
	factNumber: "Номер", numberTail: "заканчивается на %s",
	sendingOn: "включена", sentOf: "%d из %d",
	attention:     "Введите %s в WhatsApp на телефоне",
	attentionSub:  "WhatsApp → Связанные устройства → Привязка устройства → Связать по номеру телефона",
	copyCode:      "Скопировать код",
	updateApp:     "Обновите приложение Family Hub, чтобы пользоваться этой кнопкой.",
	gone:          "Здесь что-то изменилось. Обновите экран.",
	notOffered:    "Сейчас это сделать нельзя. Обновите экран.",
	busyPairing:   "За последний час запрошено слишком много кодов. Попробуйте позже.",
	noPhone:       "Введите номер телефона с вашим WhatsApp.",
	badPhone:      "Введите номер с + и кодом страны, например +44 7700 900 000.",
	alreadyPaired: "Ваш WhatsApp уже подключён.",
	tryLater:      "WhatsApp на хабе сейчас недоступен. Попробуйте через минуту.",
	pairBanned:    "WhatsApp пока ограничил этот аккаунт. Попробуйте позже.",
	pairOutdated:  "WhatsApp не принимает эту версию модуля; админ хаба должен её обновить.",
	pairRL:        "WhatsApp просит подождать перед новым кодом. Попробуйте позже.",
	failed:        "Что-то пошло не так. Попробуйте ещё раз.",
}

// textsFor picks the language of an Accept-Language value (one tag, e.g. "ru" or "ru-RU"); English otherwise.
func textsFor(acceptLanguage string) *texts {
	tag, _, _ := strings.Cut(strings.TrimSpace(acceptLanguage), ",")
	tag, _, _ = strings.Cut(tag, ";")
	primary, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(tag)), "-")
	if primary == "ru" {
		return &russian
	}
	return &english
}
